import socket as skt
import math 
import time
from datetime import datetime
import os 
import zlib
import random

# Configurações globais
MAX_BUFF_SIZE = 1024  # Tamanho máximo do buffer
SERVER_HOST = '0.0.0.0'  # Endereço do servidor
SERVER_PORT = 7070  # Porta do servidor
TIMEOUT = 2.0  # Tempo de espera por ACK
MAX_RETRIES = 5  # Máximo de tentativas de reenvio
SIMULATE_ERRORS = True  # Simular erros (apenas para testes)
DEBUG = False  # Ativar/desativar mensagens de depuração

def get_current_timestamp():
    """Retorna o timestamp atual formatado"""
    return datetime.now().strftime("%H:%M:%S %d/%m/%Y")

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
    
    # Simulação de erro (apenas para testes)
    if SIMULATE_ERRORS and random.random() < 0.05:
        packet = packet[:5] + bytes([packet[5] ^ 0xff]) + packet[6:]
    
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

class UDPServer:
    """Servidor de chat usando RDT 3.0 sobre UDP"""
    
    def __init__(self, host, port, max_buff):
        """Inicializa o servidor"""
        self.sckt = skt.socket(skt.AF_INET, skt.SOCK_DGRAM)
        self.sckt.bind((host, port))
        print(f"Servidor de Chat IF975 (RDT 3.0) iniciado em {host}:{port}")
        print("Aguardando conexões...")
        
        self.MAX_BUFF = max_buff
        self.clients = {}  # Clientes conectados {endereço: nome}
        self.incoming_file_parts = {}  # Partes de arquivos sendo recebidos
        self.sequence_numbers = {}  # Números de sequência por cliente
        self.last_acked = {}  # Último ACK confirmado por cliente
        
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

    def _send_with_rdt(self, data, address, is_ack=False, is_final=False):
        """
        Envia dados usando RDT 3.0
        Args:
            data: Dados a enviar
            address: Endereço de destino
            is_ack: Se é um ACK
            is_final: Se é o último pacote
        Returns:
            bool: True se bem-sucedido
        """
        if address not in self.sequence_numbers:
            self.sequence_numbers[address] = 0
        
        seq_num = self.sequence_numbers[address]
        packet = create_packet(seq_num, data, is_ack, is_final)
        
        retries = 0
        while retries < MAX_RETRIES:
            try:
                self.sckt.sendto(packet, address)
                self.packet_stats['sent'] += 1
                self._log_packet("SEND", {
                    'is_ack': is_ack,
                    'is_final': is_final,
                    'seq_num': seq_num,
                    'checksum_valid': True
                }, address)
                
                if is_ack:  # ACKs não precisam de confirmação
                    return True
                
                # Espera pelo ACK
                start_time = time.time()
                while time.time() - start_time < TIMEOUT:
                    try:
                        self.sckt.settimeout(TIMEOUT - (time.time() - start_time))
                        ack_data, ack_addr = self.sckt.recvfrom(self.MAX_BUFF)
                        
                        if ack_addr != address:
                            continue
                            
                        ack_info = parse_packet(ack_data)
                        self.packet_stats['received'] += 1
                        
                        if ack_info and ack_info['is_ack'] and ack_info['checksum_valid']:
                            self._log_packet("RECV", ack_info, ack_addr)
                            
                            if ack_info['seq_num'] == seq_num:  # ACK correto
                                self.sequence_numbers[address] += 1
                                self.last_acked[address] = seq_num
                                return True
                            else:  # ACK fora de sequência
                                self.packet_stats['retransmissions'] += 1
                                if DEBUG:
                                    print(f"[RDT] ACK fora de sequência. Esperado: {seq_num}, Recebido: {ack_info['seq_num']}")
                                break
                        else:  # ACK corrompido
                            if not ack_info['checksum_valid']:
                                self.packet_stats['corrupted'] += 1
                            continue
                    except skt.timeout:
                        continue
                
                # Timeout - reenvia
                retries += 1
                self.packet_stats['retransmissions'] += 1
                if DEBUG:
                    print(f"[RDT] Timeout. Reenviando pacote {seq_num} (tentativa {retries})")
                time.sleep(0.1)
                
            except Exception as e:
                if DEBUG:
                    print(f"[RDT] Erro ao enviar pacote: {e}")
                retries += 1
                time.sleep(0.5)
        
        if DEBUG:
            print(f"[RDT] Falha ao enviar pacote após {MAX_RETRIES} tentativas")
        return False

    def _log_server_chat_message(self, ip, port, username, message_text, timestamp):
        """Registra mensagem do chat"""
        print(f"{ip}:{port}/~{username}: {message_text} {timestamp}")

    def _log_server_notification(self, notification_text):
        """Registra notificação do servidor"""
        print(notification_text)

    def broadcast_to_clients(self, message_bytes, sender_address=None):
        """
        Envia mensagem para todos os clientes (exceto o remetente)
        Args:
            message_bytes: Mensagem em bytes
            sender_address: Endereço do remetente (opcional)
        """
        for client_addr in list(self.clients.keys()):
            if client_addr != sender_address:
                try:
                    # Se for NOTIFY, envia diretamente
                    if message_bytes.startswith(b"NOTIFY:"):
                        if not self._send_with_rdt(message_bytes, client_addr):
                            continue
                    else:
                        # Para mensagens normais, envia cabeçalho + conteúdo
                        header_msg_str = f"MSG_INCOMING:{sender_address[0]}:{sender_address[1]}:{self.clients[sender_address]}:{get_current_timestamp()}"
                        if not self._send_with_rdt(header_msg_str.encode('utf-8'), client_addr):
                            continue
                        
                        num_packets = math.ceil(len(message_bytes) / (self.MAX_BUFF - 20))
                        for i in range(num_packets):
                            chunk = message_bytes[i*(self.MAX_BUFF-20):(i+1)*(self.MAX_BUFF-20)]
                            is_final = (i == num_packets - 1)
                            if not self._send_with_rdt(chunk, client_addr, is_final=is_final):
                                break
                except Exception as e:
                    if DEBUG:
                        print(f"[RDT] Error broadcasting to {client_addr}: {e}")

    def handle_client_message(self, data, client_address):
        """
        Processa mensagem recebida de um cliente
        Args:
            data: Dados recebidos
            client_address: Endereço do cliente
        """
        packet_info = parse_packet(data)
        self.packet_stats['received'] += 1
        
        # Verifica se o pacote está corrompido
        if not packet_info or not packet_info['checksum_valid']:
            self.packet_stats['corrupted'] += 1
            if DEBUG:
                print(f"[RDT] Pacote corrompido recebido de {client_address}")
            
            # Envia ACK do último pacote válido
            if client_address in self.last_acked:
                last_ack = self.last_acked[client_address]
                ack_packet = create_packet(last_ack, b'', is_ack=True)
                self.sckt.sendto(ack_packet, client_address)
                self.packet_stats['acks_sent'] += 1
                self._log_packet("SEND", {
                    'is_ack': True,
                    'seq_num': last_ack,
                    'checksum_valid': True
                }, client_address)
            return
        
        self._log_packet("RECV", packet_info, client_address)
        
        # Envia ACK
        ack_packet = create_packet(packet_info['seq_num'], b'', is_ack=True)
        self.sckt.sendto(ack_packet, client_address)
        self.packet_stats['acks_sent'] += 1
        self._log_packet("SEND", {
            'is_ack': True,
            'seq_num': packet_info['seq_num'],
            'checksum_valid': True
        }, client_address)
        
        # Se for apenas um ACK, atualiza estado
        if packet_info['is_ack']:
            if client_address in self.last_acked and packet_info['seq_num'] == self.last_acked[client_address]:
                return  # Ignorar ACK duplicado
            self.last_acked[client_address] = packet_info['seq_num']
            return
        
        client_ip, client_port = client_address
        data = packet_info['data']
        
        # Se estiver recebendo partes de um arquivo
        if client_address in self.incoming_file_parts and \
           self.incoming_file_parts[client_address].get('ready_for_data', False) and \
           self.incoming_file_parts[client_address]['total_packets'] > 0:
            
            file_info = self.incoming_file_parts[client_address]
            file_info['parts'].append(data)
            
            # Se recebeu todas as partes
            if len(file_info['parts']) == file_info['total_packets']:
                full_message_content_bytes = b"".join(file_info['parts'])
                try:
                    message_text = full_message_content_bytes.decode('utf-8')
                except UnicodeDecodeError:
                    message_text = full_message_content_bytes.decode('latin-1', errors='replace')
                    if DEBUG:
                        print(f"[DEBUG] Mensagem de {client_address} decodificada com fallback (latin-1).")

                original_sender_username = file_info['username']
                del self.incoming_file_parts[client_address]

                # Exibe e retransmite a mensagem
                server_timestamp = get_current_timestamp()
                self._log_server_chat_message(client_ip, client_port, original_sender_username, message_text, server_timestamp)
                
                if message_text.startswith("CMD:") or message_text.startswith("NOTIFY:"):
                    return
                    
                self.broadcast_to_clients(full_message_content_bytes, client_address)
            return
        
        # Processa comandos e mensagens textuais
        try:
            message_str = data.decode('utf-8')

            if message_str.startswith("CMD:HI:"):
                parts = message_str.split(':', 2)
                if len(parts) == 3:
                    username = parts[2]
                    self.clients[client_address] = username
                    # Apenas o servidor mostra no seu log
                    self._log_server_notification(f"{username} entrou na sala.")
                    # Envia notificação apenas para outros clientes (exceto o novo)
                    if len(self.clients) > 1:  # Se já houver outros clientes
                        notification = f"NOTIFY:{username} entrou na sala."
                        self.broadcast_to_clients(notification.encode('utf-8'), sender_address=client_address)

            elif message_str.startswith("CMD:BYE"):
                if client_address in self.clients:
                    username = self.clients.pop(client_address)
                    self._log_server_notification(f"{username} saiu da sala.")
                    # Envia notificação para todos os clientes restantes
                    notification = f"NOTIFY:{username} saiu da sala."
                    self.broadcast_to_clients(notification.encode('utf-8'))

            elif message_str.startswith("MSG_UPLOAD_START:"):  # Início de upload
                if client_address not in self.clients:
                    return
                    
                parts = message_str.split(':', 1)
                if len(parts) == 2:
                    try:
                        num_packets = int(parts[1])
                        self.incoming_file_parts[client_address] = {
                            'username': self.clients[client_address],
                            'parts': [],
                            'total_packets': num_packets,
                            'ready_for_data': True
                        }
                    except ValueError:
                        pass

        except UnicodeDecodeError:
            pass
        except Exception as e:
            if DEBUG:
                print(f"[DEBUG] Erro ao processar mensagem: {e}")

    def run(self):
        """Loop principal do servidor"""
        if DEBUG:
            print("[RDT] Servidor iniciado com RDT 3.0")
            print(f"[RDT] Configuração: Timeout={TIMEOUT}s, Max Retries={MAX_RETRIES}")
        
        while True:
            try:
                data, client_address = self.sckt.recvfrom(self.MAX_BUFF + 20)
                self.handle_client_message(data, client_address)

                # Exibe estatísticas periodicamente
                if DEBUG and self.packet_stats['received'] % 10 == 0:
                    print("\n[STATS] Estatísticas:")
                    print(f"Enviados: {self.packet_stats['sent']}")
                    print(f"Recebidos: {self.packet_stats['received']}")
                    print(f"ACKs: {self.packet_stats['acks_sent']}")
                    print(f"Retrans: {self.packet_stats['retransmissions']}")
                    print(f"Corruptos: {self.packet_stats['corrupted']}\n")

            except skt.timeout:
                continue
            except ConnectionResetError:
                if client_address in self.clients:
                    username = self.clients.pop(client_address)
                    self._log_server_notification(f"{username} saiu (conexão perdida).")
                    notification = f"NOTIFY:{username} saiu da sala."
                    self.broadcast_to_clients(notification.encode('utf-8'))
                if client_address in self.incoming_file_parts:
                    del self.incoming_file_parts[client_address]
            except Exception as e:
                if DEBUG:
                    print(f"[RDT] Erro no loop principal: {e}")

    def close(self):
        """Encerra o servidor"""
        if DEBUG:
            print("\n[STATS] Estatísticas Finais:")
            print(f"Enviados: {self.packet_stats['sent']}")
            print(f"Recebidos: {self.packet_stats['received']}")
            print(f"ACKs: {self.packet_stats['acks_sent']}")
            print(f"Retrans: {self.packet_stats['retransmissions']}")
            print(f"Corruptos: {self.packet_stats['corrupted']}")
        print("Servidor encerrando.")
        self.sckt.close()

if __name__ == '__main__':
    server = UDPServer(SERVER_HOST, SERVER_PORT, MAX_BUFF_SIZE)
    try:
        server.run()
    except KeyboardInterrupt:
        print("\nServidor interrompido pelo usuário.")
    finally:
        server.close()