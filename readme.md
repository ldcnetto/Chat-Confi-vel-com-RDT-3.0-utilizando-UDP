# Chat Confiável com RDT 3.0 utilizando UDP

## Descrição do Projeto

Este projeto implementa um sistema de chat em rede com transferência confiável de mensagens utilizando o protocolo RDT 3.0 sobre UDP. Desenvolvido em Python, o sistema consiste em um servidor central e múltiplos clientes que podem trocar mensagens em uma sala única, com garantia de entrega mesmo em condições adversas de rede.

**Principais características**:

- Comunicação confiável baseada no protocolo RDT 3.0
- Suporte a múltiplos clientes simultâneos
- Fragmentação automática de mensagens grandes
- Detecção e correção de erros de transmissão
- Notificações de entrada/saída de usuários
- Estatísticas detalhadas de operação

## Requisitos Técnicos

- Python 3.6 ou superior
- Bibliotecas padrão do Python (socket, threading, zlib, etc.)
- Acesso à rede para comunicação entre máquinas (opcional)

## Como Executar

### Servidor

```bash
python server_chat_rdt.py
```

**Configurações opcionais** (editar no código):

- `SERVER_HOST`: Endereço de escuta (padrão: '0.0.0.0')
- `SERVER_PORT`: Porta do servidor (padrão: 7070)
- `DEBUG`: Ativar modo detalhado de logs (padrão: False)

### Cliente

```bash
python client_chat_rdt.py
```

**Configurações opcionais**:

- `SERVER_HOST`: Endereço do servidor (padrão: '127.0.0.1')
- `DEBUG`: Ativar logs detalhados (padrão: False)

## Funcionalidades

### Comandos do Cliente

| Comando                              | Descrição                             |
| ------------------------------------ | ------------------------------------- |
| `Digite seu nome de usuário: <nome>` | Conecta-se à sala de chat             |
| `bye`                                | Desconecta da sala                    |
| Qualquer outra mensagem              | Envia mensagem para todos os usuários |

### Formato das Mensagens

```
<IP>:<PORTA>/~<nome_usuario>: <mensagem> <hora-data>
```

Exemplo:

```
192.168.1.10:54321/~gabi: Olá pessoal! 14:30:45 15/08/2023
```

## Arquitetura RDT 3.0

### Estrutura do Pacote

```
[FLAGS][SEQUÊNCIA 4B][CHECKSUM 4B][DADOS]
```

- **Flags**: Controle (ACK, FINAL)
- **Número de sequência**: Identificação única do pacote
- **Checksum**: Verificação de integridade (CRC32)
- **Dados**: Conteúdo da mensagem (até 1024 bytes)

### Mecanismos de Confiabilidade

1. **Checksum**: Detecção de erros em bits
2. **Números de sequência**: Identificação de pacotes
3. **ACKs**: Confirmação de recebimento
4. **Timeout e retransmissão**: Recuperação de pacotes perdidos
5. **Controle de fluxo**: Gerência de pacotes fora de ordem

## Estatísticas (Modo DEBUG)

O sistema coleta diversas métricas de operação:

- Pacotes enviados/recebidos
- Retransmissões realizadas
- Pacotes corrompidos detectados
- ACKs enviados

## Testes e Validação

### Cenários testados:

1. Envio de mensagens curtas e longas
2. Simulação de perda de pacotes
3. Corrupção de dados artificial
4. Múltiplos clientes simultâneos
5. Desconexões abruptas

### Como simular erros:

Editar no servidor:

```python
SIMULATE_ERRORS = True  # Ativa corrupção aleatória de pacotes
```

## Documentação Adicional

### Estrutura de Arquivos

```
.
├── client_chat_rdt.py     # Implementação do cliente
├── server_chat_rdt.py     # Implementação do servidor
└── README.md              # Este arquivo
```

### Diagrama de Sequência (Resumido)

1. Cliente → Servidor: Conexão (hi)
2. Servidor → Todos: Notificação de entrada
3. Cliente → Servidor: Mensagem (fragmentada)
4. Servidor → Cliente: ACK para cada fragmento
5. Servidor → Outros clientes: Retransmissão da mensagem
6. Cliente → Servidor: Desconexão (bye)
