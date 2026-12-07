"""
Processo Trabalhador (Worker Node).
Conecta ao servidor Master, recebe blocos de busca de senhas,
executa força bruta local e reporta resultados.
"""

import hashlib
import itertools
import socket
import sys
import threading
from protocol import MessageType, read_message, send_message

MASTER_HOST = "127.0.0.1"
MASTER_PORT = 5050


class DistributedWorker:

    def __init__(self, host=MASTER_HOST, port=MASTER_PORT):
        self.host = host
        self.port = port
        self.worker_id = None
        self.sock = None
        self.abort_current_task = threading.Event()
        self.running = True

    def start(self):
        """Estabelece conexão TCP com o Master e se registra no cluster."""
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.connect((self.host, self.port))

            # Envia mensagem de registro
            send_message(self.sock, {"type": MessageType.REGISTER_WORKER})

            resp = read_message(self.sock)
            if resp and resp.get("type") == MessageType.REGISTER_OK:
                self.worker_id = resp.get("worker_id")
                print(f"[{self.worker_id}] Conectado ao Master com sucesso!")
            else:
                print("Falha ao registrar worker.")
                return

            # Loop de execução de tarefas
            while self.running:
                msg = read_message(self.sock)
                if not msg:
                    break

                m_type = msg.get("type")

                if m_type == MessageType.TASK_ASSIGN:
                    task = msg.get("task")
                    self.abort_current_task.clear()
                    self.process_task(task)

                elif m_type == MessageType.TASK_ABORT:
                    self.abort_current_task.set()

        except KeyboardInterrupt:
            print(f"\n[{self.worker_id}] Finalizando nó worker...")
        except Exception as e:
            print(f"[{self.worker_id}] Conexão perdida com o Master: {e}")
        finally:
            if self.sock:
                self.sock.close()

    def process_task(self, task):
        """Executa a busca local na faixa atribuída pelo Master."""
        task_id = task["task_id"]
        target_hash = task["target_hash"]
        algo = task["algo"]
        prefix = task["prefix"]
        max_len = task["max_len"]
        charset = task["charset"]

        print(
            f"[{self.worker_id}] Processando Tarefa #{task_id}: prefixo '{prefix}' (tam 1..{max_len})..."
        )

        found_password = None

        # Testa comprimentos a partir de 1 até max_len com o prefixo fixado
        for length in range(1, max_len + 1):
            if self.abort_current_task.is_set():
                print(f"[{self.worker_id}] Tarefa #{task_id} cancelada remotamente.")
                return

            if length == 1:
                candidates = [prefix]
            else:
                candidates = (
                    prefix + "".join(comb)
                    for comb in itertools.product(charset, repeat=length - 1)
                )

            for cand in candidates:
                if self.abort_current_task.is_set():
                    print(
                        f"[{self.worker_id}] Tarefa #{task_id} cancelada remotamente."
                    )
                    return

                # Cálculo do hash da tentativa
                h = hashlib.new(algo, cand.encode("utf-8")).hexdigest()
                if h == target_hash:
                    found_password = cand
                    break

            if found_password:
                break

        if found_password:
            print(f"[{self.worker_id}] >>> SENHA ENCONTRADA: '{found_password}' <<<")
            send_message(
                self.sock,
                {
                    "type": MessageType.TASK_SUCCESS,
                    "task_id": task_id,
                    "password": found_password,
                },
            )
        else:
            send_message(
                self.sock,
                {"type": MessageType.TASK_EXHAUSTED, "task_id": task_id},
            )


if __name__ == "__main__":
    host = sys.argv[1] if len(sys.argv) > 1 else MASTER_HOST
    port = int(sys.argv[7]) if len(sys.argv) > 2 else MASTER_PORT
    worker = DistributedWorker(host, port)
    worker.start()
