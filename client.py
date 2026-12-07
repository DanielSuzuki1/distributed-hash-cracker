"""
Cliente Interativo (CLI Client).
Permite ao usuário submeter um hash para ser quebrado pelo cluster distribuído.
"""

import argparse
import socket
import sys
from protocol import MessageType, read_message, send_message

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 5050


def main():
    parser = argparse.ArgumentParser(
        description="Cliente do Quebrador de Hashes Distribuído"
    )
    parser.add_argument(
        "--hash", required=True, help="Hash a ser quebrado (ex: SHA-256 ou MD5)"
    )
    parser.add_argument(
        "--algo",
        default="sha256",
        choices=["sha256", "md5", "sha1"],
        help="Algoritmo de hash (padrão: sha256)",
    )
    parser.add_argument(
        "--max-len",
        type=int,
        default=4,
        help="Tamanho máximo de caracteres da senha (padrão: 4)",
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help="Endereço IP do Master")
    parser.add_argument(
        "--port", type=int, default=DEFAULT_PORT, help="Porta do Master"
    )

    args = parser.parse_args()

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((args.host, args.port))
    except Exception as e:
        print(f"Erro ao conectar ao Master ({args.host}:{args.port}): {e}")
        sys.exit(1)

    print(f"\n[CLIENTE] Conectado ao cluster em {args.host}:{args.port}")
    print(f"[CLIENTE] Enviando requisição para quebrar o hash: {args.hash}")

    req = {
        "type": MessageType.SUBMIT_JOB,
        "hash": args.hash,
        "algo": args.algo,
        "max_len": args.max_len,
    }
    send_message(sock, req)

    print(
        "[CLIENTE] Processamento distribuído em andamento... Aguardando resposta...\n"
    )

    resp = read_message(sock)
    sock.close()

    if not resp:
        print("[CLIENTE] O servidor encerrou a conexão sem resposta.")
        return

    status = resp.get("status")
    elapsed = resp.get("elapsed_time")

    print("=" * 60)
    print("               RESULTADO DO PROCESSAMENTO")
    print("=" * 60)
    if status == "CRACKED":
        print(f"Status:             SUCESSO (Senha Encontrada)")
        print(f"Senha Revelada:     {resp.get('password')}")
        print(f"Nó Responsável:     {resp.get('found_by')}")
        print(f"Tempo Decorrido:    {elapsed} segundos")
    else:
        print(f"Status:             NÃO ENCONTRADA")
        print(f"Tempo Decorrido:    {elapsed} segundos")
    print("=" * 60)


if __name__ == "__main__":
    main()
