"""
Módulo de Protocolo de Comunicação Distribuída.
Define os tipos de mensagens e as funções de envio/recebimento
estruturadas em JSON sobre Sockets TCP.
"""

import json
import socket


class MessageType:
    # Mensagens de Registro e Conexão
    REGISTER_WORKER = "REGISTER_WORKER"
    REGISTER_OK = "REGISTER_OK"

    # Mensagens de Tarefa do Mestre para o Worker
    TASK_ASSIGN = "TASK_ASSIGN"
    TASK_ABORT = "TASK_ABORT"

    # Mensagens de Resposta do Worker para o Mestre
    TASK_SUCCESS = "TASK_SUCCESS"
    TASK_EXHAUSTED = "TASK_EXHAUSTED"

    # Mensagens do Cliente para o Mestre
    SUBMIT_JOB = "SUBMIT_JOB"
    JOB_STATUS = "JOB_STATUS"
    JOB_RESULT = "JOB_RESULT"


def send_message(sock: socket.socket, message_dict: dict) -> None:
    """Serializa o dicionário em JSON e transmite com terminador newline."""
    payload = json.dumps(message_dict) + "\n"
    sock.sendall(payload.encode("utf-8"))


def read_message(sock: socket.socket) -> dict:
    """Lê do socket TCP byte a byte até encontrar o delimitador de fim de mensagem."""
    buffer = ""
    while True:
        data = sock.recv(1024).decode("utf-8")
        if not data:
            return None  # Conexão encerrada
        buffer += data
        if "\n" in buffer:
            line, _ = buffer.split("\n", 1)
            return json.loads(line.strip())
