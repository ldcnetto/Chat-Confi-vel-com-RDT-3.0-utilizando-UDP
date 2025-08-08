import socket as skt
import os
import math
import time
import threading
import tempfile
import zlib

# Configurações globais
MAX_BUFF_SIZE = 1024  # Tamanho máximo do buffer
SERVER_HOST = '127.0.0.1'  # Endereço do servidor
SERVER_PORT = 7070  # Porta do servidor
CLIENT_HOST = '0.0.0.0'  # Endereço para bind do cliente
TIMEOUT = 2.0  # Tempo de espera por ACK
MAX_RETRIES = 5  # Máximo de tentativas de reenvio
DEBUG = False  # Ativar/desativar mensagens de depuração

def get_packet_amount(file_path, max_buff):
    """Calcula quantos pacotes serão necessários para o arquivo"""
    if not os.path.exists(file_path): 
        return 0
    fsize = os.stat(file_path).st_size
    return math.ceil(fsize / (max_buff - 20))

def create_temp_txt_file(message_content):
    """Cria um arquivo temporário com a mensagem"""
    temp_file = tempfile.NamedTemporaryFile(delete=False, suffix=".txt", mode="w", encoding="utf-8")
    temp_file.write(message_content)
    temp_file.close()
    return temp_file.name

def calculate_checksum(data):
    """Calcula o checksum CRC32 dos dados"""
    return zlib.crc32(data) & 0xffffffff

def create_packet(seq_num, data, is_ack=False, is_final=False):
    """
    Cria um pacote com cabeçalho RDT
    Args:
        seq_num: Número de sequência
        data: Dados a serem enviados
        is_ack: Se é um pacote ACK
        is_final: Se é o último pacote da mensagem
    Returns:
        bytes: Pacote pronto para envio
    """
    flags = 0
    if is_ack:
        flags |= 0b10000000
    if is_final:
        flags |= 0b01000000
    
    # Monta o cabeçalho sem checksum
    header = bytes([
        flags,
        (seq_num >> 24) & 0xff,
        (seq_num >> 16) & 0xff,
        (seq_num >> 8) & 0xff,
        seq_num & 0xff,
        0, 0, 0, 0  # Espaço para checksum
    ])
    
    packet = header + data
    checksum = calculate_checksum(packet)
    
    # Monta o pacote final com checksum
    packet = bytes([
        flags,
        (seq_num >> 24) & 0xff,
        (seq_num >> 16) & 0xff,
        (seq_num >> 8) & 0xff,
        seq_num & 0xff,
        (checksum >> 24) & 0xff,
        (checksum >> 16) & 0xff,
        (checksum >> 8) & 0xff,
        checksum & 0xff
    ]) + data
    
    return packet

def parse_packet(packet):
    """
    Interpreta um pacote recebido
    Args:
        packet: Pacote recebido
    Returns:
        dict: Informações do pacote ou None se inválido
    """
    if len(packet) < 9:
        return None
    
    try:
        flags = packet[0]
        seq_num = (packet[1] << 24) | (packet[2] << 16) | (packet[3] << 8) | packet[4]
        received_checksum = (packet[5] << 24) | (packet[6] << 16) | (packet[7] << 8) | packet[8]
        
        # Verifica checksum
        header_without_checksum = packet[:5] + bytes(4) + packet[9:]
        calculated_checksum = calculate_checksum(header_without_checksum)
        
        is_ack = bool(flags & 0b10000000)
        is_final = bool(flags & 0b01000000)
        data = packet[9:]
        
        return {
            'is_ack': is_ack,
            'is_final': is_final,
            'seq_num': seq_num,
            'checksum_valid': received_checksum == calculated_checksum,
            'data': data
        }
    except:
        return None

class UDPClient:
    """Cliente de chat usando RDT 3.0 sobre UDP"""
    
    def __init__(self, server_host, server_port, max_buff, client_bind_port=0):
        """Inicializa o cliente"""
        self.sckt = skt.socket(skt.AF_INET, skt.SOCK_DGRAM)
        try:
            self.sckt.bind((CLIENT_HOST, client_bind_port))
        except OSError as e:
            print(f"[CLIENT_ERROR] Bind error: {e}")
            raise
            
        self.client_ip, self.client_port = self.sckt.getsockname()
        print(f"[CLIENT] Bound to {self.client_ip}:{self.client_port}")
        if DEBUG:
            print(f"[RDT] Configuração: Timeout={TIMEOUT}s, Max Retries={MAX_RETRIES}")

        self.sckt.settimeout(1.0)
        self.server_address = (server_host, server_port)
        self.MAX_BUFF = max_buff
        self.username = None
        self.stop_event = threading.Event()  # Evento para parar threads
        self.prompt_lock = threading.Lock()  # Lock para o prompt
        self.receiving_message_data = {}  # Dados de mensagem sendo recebida
        self.sequence_number = 0  # Número de sequência atual
        self.last_acked = -1  # Último ACK recebido
        
        # Estatísticas
        self.packet_stats = {
            'sent': 0,
            'received': 0,
            'retransmissions': 0,
            'corrupted': 0,
            'acks_sent': 0
        }

    def _log_packet(self, direction, packet_info, address=None):
        """Registra informações do pacote (se DEBUG=True)"""
        if not DEBUG:
            return
            
        if packet_info['is_ack']:
            ptype = "ACK"
        elif packet_info.get('is_final', False):
            ptype = "FINAL"
        else:
            ptype = "DATA"
        
        status = "OK" if packet_info.get('checksum_valid', True) else "CORRUPT"
        addr_str = f"{address[0]}:{address[1]}" if address else ""
        print(f"[PKT] {direction} {ptype} seq={packet_info['seq_num']} {status} {addr_str}")

    def _send_with_rdt(self, data, is_final=False):
        """
        Envia dados usando RDT 3.0
        Args:
            data: Dados a enviar
            is_final: Se é o último pacote
        Returns:
            bool: True se bem-sucedido
        """
        packet = create_packet(self.sequence_number, data, is_final=is_final)
        
        retries = 0
        ack_received = False
        last_ack = None
        
        while retries < MAX_RETRIES and not ack_received:
            try:
                self.sckt.sendto(packet, self.server_address)
                self.packet_stats['sent'] += 1
                self._log_packet("SEND", {
                    'is_ack': False,
                    'is_final': is_final,
                    'seq_num': self.sequence_number,
                    'checksum_valid': True
                }, self.server_address)
                
                # Espera pelo ACK
                start_time = time.time()
                while time.time() - start_time < TIMEOUT and not ack_received:
                    try:
                        self.sckt.settimeout(TIMEOUT - (time.time() - start_time))
                        ack_data, ack_addr = self.sckt.recvfrom(self.MAX_BUFF + 20)
                        
                        if ack_addr != self.server_address:
                            continue
                            
                        ack_info = parse_packet(ack_data)
                        self.packet_stats['received'] += 1
                        
                        if ack_info and ack_info['is_ack'] and ack_info['checksum_valid']:
                            self._log_packet("RECV", ack_info, ack_addr)
                            
                            if ack_info['seq_num'] == self.sequence_number:  # ACK correto
                                self.sequence_number += 1
                                self.last_acked = ack_info['seq_num']
                                ack_received = True
                                return True
                            else:  # ACK fora de sequência
                                last_ack = ack_info['seq_num']
                    except skt.timeout:
                        continue
                
                # Timeout - reenvia
                if not ack_received:
                    retries += 1
                    self.packet_stats['retransmissions'] += 1
                    if DEBUG:
                        print(f"[RDT] Timeout. Reenviando pacote {self.sequence_number} (tentativa {retries})")
                    time.sleep(0.1)
                    
            except Exception as e:
                if DEBUG:
                    print(f"[RDT] Erro ao enviar pacote: {e}")
                retries += 1
                time.sleep(0.5)
        
        if not ack_received and DEBUG:
            print(f"[RDT] Falha ao enviar pacote após {MAX_RETRIES} tentativas")
        return ack_received

    def send_message_file(self, message_content):
        """
        Envia uma mensagem como arquivo .txt
        Args:
            message_content: Conteúdo da mensagem
        """
        temp_file_path = None
        try:
            if not message_content.strip():
                return

            # Cria arquivo temporário
            temp_file_path = create_temp_txt_file(message_content)
            num_packets = get_packet_amount(temp_file_path, self.MAX_BUFF)

            # Verifica se há dados para enviar
            if num_packets == 0 and os.path.exists(temp_file_path) and os.stat(temp_file_path).st_size > 0:
                num_packets = 1
            elif num_packets == 0:
                if temp_file_path and os.path.exists(temp_file_path): 
                    os.remove(temp_file_path)
                return

            # Envia cabeçalho com número de pacotes
            start_msg_upload = f"MSG_UPLOAD_START:{num_packets}"
            if not self._send_with_rdt(start_msg_upload.encode('utf-8')):
                raise Exception("Falha ao enviar cabeçalho")
            
            # Envia os pacotes com o conteúdo
            with open(temp_file_path, 'rb') as f:
                for i in range(num_packets):
                    chunk = f.read(self.MAX_BUFF - 20)
                    if not chunk: 
                        break
                    is_final = (i == num_packets - 1)
                    if not self._send_with_rdt(chunk, is_final=is_final):
                        raise Exception(f"Falha ao enviar pacote {i+1}/{num_packets}")
                    time.sleep(0.001)  # Pequena pausa entre pacotes
        except Exception as e:
            with self.prompt_lock:
                print("\r" + " " * 80 + "\r", end="")
                print(f"[CLIENT_ERROR] Erro ao enviar mensagem: {e}")
                self._display_prompt()
        finally:
            if temp_file_path and os.path.exists(temp_file_path):
                os.remove(temp_file_path)

    def _display_prompt(self):
        """Exibe o prompt de entrada"""
        if not self.stop_event.is_set():
            print("> ", end="", flush=True)

    def _handle_incoming_server_data(self, data):
        """
        Processa dados recebidos do servidor
        Args:
            data: Dados recebidos
        """
        packet_info = parse_packet(data)
        self.packet_stats['received'] += 1
        
        # Verifica se o pacote está corrompido
        if not packet_info or not packet_info['checksum_valid']:
            self.packet_stats['corrupted'] += 1
            if DEBUG:
                print(f"[RDT] Pacote corrompido recebido")
            
            # Envia ACK do último pacote válido
            if self.last_acked >= 0:
                ack_packet = create_packet(self.last_acked, b'', is_ack=True)
                self.sckt.sendto(ack_packet, self.server_address)
                self.packet_stats['acks_sent'] += 1
                self._log_packet("SEND", {
                    'is_ack': True,
                    'seq_num': self.last_acked,
                    'checksum_valid': True
                }, self.server_address)
            return
        
        self._log_packet("RECV", packet_info, self.server_address)
        
        # Envia ACK
        ack_packet = create_packet(packet_info['seq_num'], b'', is_ack=True)
        self.sckt.sendto(ack_packet, self.server_address)
        self.packet_stats['acks_sent'] += 1
        self._log_packet("SEND", {
            'is_ack': True,
            'seq_num': packet_info['seq_num'],
            'checksum_valid': True
        }, self.server_address)
        
        if packet_info['is_ack']:  # Ignora ACKs
            return
        
        data = packet_info['data']
        
        # Se estiver recebendo partes de uma mensagem
        if 'header_info' in self.receiving_message_data:
            self.receiving_message_data['parts'].append(data)
            
            # Se for o último pacote
            if packet_info['is_final']:
                with self.prompt_lock:
                    print("\r" + " " * 80 + "\r", end="")
                    full_content = b"".join(self.receiving_message_data['parts'])
                    try:
                        message_text = full_content.decode('utf-8')
                        # Exibe mensagens normais, ignora comandos
                        if not (message_text.startswith("CMD:") or 
                               message_text.startswith("MSG_UPLOAD_START:") or
                               message_text.startswith("NOTIFY:")):
                            h = self.receiving_message_data['header_info']
                            print(f"{h['ip']}:{h['port']}/~{h['username']}: {message_text} {h['timestamp']}")
                    except UnicodeDecodeError:
                        pass
                    self.receiving_message_data = {}
                    self._display_prompt()
            return
        
        # Processa comandos e notificações
        try:
            message_str = data.decode('utf-8')

            # Trata notificações
            if message_str.startswith("NOTIFY:"):
                notification = message_str.split(':', 1)[1]
                # Não mostra a própria notificação de entrada
                if not notification.endswith(f"{self.username} entrou na sala."):
                    with self.prompt_lock:
                        print("\r" + " " * 80 + "\r", end="")
                        print(notification)
                        self._display_prompt()
                return
                
            # Trata cabeçalho de mensagem
            elif message_str.startswith("MSG_INCOMING:"):
                parts = message_str[len("MSG_INCOMING:"):].split(':', 3)
                if len(parts) == 4:
                    self.receiving_message_data = {
                        'header_info': {
                            'ip': parts[0],
                            'port': parts[1],
                            'username': parts[2],
                            'timestamp': parts[3]
                        },
                        'parts': []
                    }
                return
        except UnicodeDecodeError:
            pass
        
        # Se estiver recebendo partes de mensagem
        if 'header_info' in self.receiving_message_data:
            self.receiving_message_data['parts'].append(data)
            
            if packet_info['is_final']:
                with self.prompt_lock:
                    print("\r" + " " * 80 + "\r", end="")
                    full_content = b"".join(self.receiving_message_data['parts'])
                    try:
                        message_text = full_content.decode('utf-8')
                        h = self.receiving_message_data['header_info']
                        print(f"{h['ip']}:{h['port']}/~{h['username']}: {message_text} {h['timestamp']}")
                    except UnicodeDecodeError:
                        pass
                    self.receiving_message_data = {}
                    self._display_prompt()

    def receive_messages(self):
        """Thread para receber mensagens do servidor"""
        while not self.stop_event.is_set():
            try:
                data, server_addr = self.sckt.recvfrom(self.MAX_BUFF + 20)
                if server_addr == self.server_address:
                    self._handle_incoming_server_data(data)
                    
                    # Exibe estatísticas periodicamente
                    if DEBUG and not self.receiving_message_data and self.packet_stats['received'] % 10 == 0:
                        with self.prompt_lock:
                            print("\n[STATS] Estatísticas:")
                            print(f"Enviados: {self.packet_stats['sent']}")
                            print(f"Recebidos: {self.packet_stats['received']}")
                            print(f"ACKs: {self.packet_stats['acks_sent']}")
                            print(f"Retrans: {self.packet_stats['retransmissions']}")
                            print(f"Corruptos: {self.packet_stats['corrupted']}\n")
                            self._display_prompt()
                            
            except skt.timeout:
                continue
            except ConnectionResetError:
                with self.prompt_lock:
                    print("\r" + " " * 80 + "\r", end="")
                    print("[CLIENT_ERROR] Conexão resetada pelo servidor")
                    self._display_prompt()
            except OSError as e:
                if self.stop_event.is_set(): 
                    break
                with self.prompt_lock:
                    print("\r" + " " * 80 + "\r", end="")
                    print(f"[CLIENT_ERROR] Erro de socket: {e}")
                    self._display_prompt()
                break
            except Exception as e:
                with self.prompt_lock:
                    print("\r" + " " * 80 + "\r", end="")
                    print(f"[CLIENT_ERROR] Erro geral: {e}")
                    self._display_prompt()

    def run(self):
        """Loop principal do cliente"""
        self.username = input("Digite seu nome de usuário: ")
        if not self.username.strip():
            print("Nome de usuário não pode ser vazio.")
            return

        # Envia comando de conexão
        connect_cmd = f"CMD:HI:{self.username}"
        if not self._send_with_rdt(connect_cmd.encode('utf-8')):
            print("[CLIENT_ERROR] Falha ao conectar")
            return

        print("[CLIENT] Escutando por mensagens...")
        receiver_thread = threading.Thread(target=self.receive_messages, daemon=True)
        receiver_thread.start()

        print(f"Conectado como {self.username}. Digite sua mensagem ou 'bye' para sair.")
        self._display_prompt()

        try:
            while not self.stop_event.is_set():
                user_input = input()

                if self.stop_event.is_set(): break

                with self.prompt_lock: 
                    if user_input.strip().lower() == "bye":
                        if not self._send_with_rdt("CMD:BYE".encode('utf-8')):
                            print("[CLIENT_ERROR] Falha ao enviar BYE")
                        print("Desconectando...") 
                        self.stop_event.set()
                        break
                    elif user_input.strip():
                        self.send_message_file(user_input)
                    
                    if not self.stop_event.is_set() and user_input.strip().lower() != "bye":
                        self._display_prompt()
        
        except KeyboardInterrupt:
            with self.prompt_lock:
                print("\nDesconectando (Ctrl+C)...")
                # Envia comando de saída mesmo quando desconecta com Ctrl+C
                if self.username and not self.stop_event.is_set():
                    if not self._send_with_rdt("CMD:BYE".encode('utf-8')):
                        print("[CLIENT_ERROR] Falha ao enviar BYE")
                    time.sleep(0.5)
                self.stop_event.set()
        finally:
            self.stop_event.set()
            if DEBUG:
                print("\n[STATS] Estatísticas Finais:")
                print(f"Enviados: {self.packet_stats['sent']}")
                print(f"Recebidos: {self.packet_stats['received']}")
                print(f"ACKs: {self.packet_stats['acks_sent']}")
                print(f"Retrans: {self.packet_stats['retransmissions']}")
                print(f"Corruptos: {self.packet_stats['corrupted']}")
            
            print("[CLIENT] Encerrando...")
            if receiver_thread.is_alive():
                receiver_thread.join(timeout=1.0)
            self.close()
            print("[CLIENT] Finalizado.")

    def close(self):
        """Fecha a conexão do cliente"""
        if self.sckt:
            try:
                self.sckt.close()
            except Exception as e:
                print(f"[CLIENT_WARN] Erro ao fechar socket: {e}")
            finally:
                self.sckt = None

if __name__ == '__main__':
    client_bind_port_arg = 0  # 0 = porta aleatória
    try:
        client = UDPClient(SERVER_HOST, SERVER_PORT, MAX_BUFF_SIZE, client_bind_port=client_bind_port_arg)
        client.run()
    except OSError as e:
        print(f"[CLIENT_FATAL_ERROR] Erro de OS: {e}")
    except Exception as e:
        print(f"[CLIENT_FATAL_ERROR] Erro inesperado: {e}")