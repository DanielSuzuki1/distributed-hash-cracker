"""
Servidor Mestre (Master Node / Coordenador).
Gerencia o registro de workers, a distribuição de tarefas em lotes (chunks),
a fila de reprocessamento por falhas e o atendimento de requisições de clientes.
"""

import socket
import string
import threading
import time
from protocol import MessageType, read_message, send_message

MASTER_HOST = "0.0.0.0"
MASTER_PORT = 5050

# Alfabeto de busca padrão: letras minúsculas e dígitos
CHARSET = string.ascii_lowercase + string.digits


class DistributedMaster:

    def __init__(self, host=MASTER_HOST, port=MASTER_PORT):
        self.host = host
        self.port = port
        self.workers = {}  # worker_id -> socket
        self.worker_counter = 0

        # Controle de Tarefas
        self.active_job = None
        self.tasks_queue = []
        self.tasks_in_progress = {}  # task_id -> {range, worker_id}
        self.task_counter = 0

        self.lock = threading.Lock()
        self.job_found_event = threading.Event()
        self.cracked_password = None
        self.winning_worker = None

    def start(self):
        """Inicia o socket do Master e aceita conexões concorrentes."""
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind((self.host, self.port))
        server_sock.listen(10)
        print(f"[MASTER] Servidor Coordenador ativo em {self.host}:{self.port}")

        while True:
            client_sock, addr = server_sock.accept()
            t = threading.Thread(
                target=self.handle_connection, args=(client_sock, addr)
            )
            t.daemon = True
            t.start()

    def handle_connection(self, sock, addr):
        """Identifica se o processo conectado é um Worker ou um Cliente."""
        try:
            msg = read_message(sock)
            if not msg:
                return

            msg_type = msg.get("type")

            if msg_type == MessageType.REGISTER_WORKER:
                self.register_worker(sock, addr)
            elif msg_type == MessageType.SUBMIT_JOB:
                self.handle_client_job(sock, msg)
            else:
                sock.close()
        except Exception as e:
            print(f"[MASTER - ERRO] Falha no handshake com {addr}: {e}")
            sock.close()

    def register_worker(self, sock, addr):
        """Registra um novo worker no cluster."""
        with self.lock:
            self.worker_counter += 1
            w_id = f"worker-{self.worker_counter}"
            self.workers[w_id] = sock

        print(f"[MASTER] Novo Worker registrado: {w_id} ({addr}:{addr[1]})")
        send_message(
            sock,
            {
                "type": MessageType.REGISTER_OK,
                "worker_id": w_id,
                "status": "ready",
            },
        )

        # Se houver tarefas na fila de um job ativo, despacha imediatamente
        self.dispatch_pending_tasks()

        # Mantém a thread escutando respostas e monitorando falhas do worker
        self.listen_worker(w_id, sock)

    def listen_worker(self, w_id, sock):
        """Escuta as mensagens do Worker e detecta falhas por desconexão."""
        try:
            while True:
                msg = read_message(sock)
                if not msg:
                    break

                m_type = msg.get("type")
                task_id = msg.get("task_id")

                if m_type == MessageType.TASK_SUCCESS:
                    found_pwd = msg.get("password")
                    print(
                        f"\n[MASTER] SUCESSO! Senha '{found_pwd}' encontrada por {w_id}!"
                    )
                    with self.lock:
                        self.cracked_password = found_pwd
                        self.winning_worker = w_id
                        if task_id in self.tasks_in_progress:
                            del self.tasks_in_progress[task_id]
                        self.job_found_event.set()
                        # Avisa os demais workers para abortarem
                        self.broadcast_abort()

                elif m_type == MessageType.TASK_EXHAUSTED:
                    # Worker terminou a fatia sem encontrar
                    with self.lock:
                        if task_id in self.tasks_in_progress:
                            del self.tasks_in_progress[task_id]
                    # Despacha a próxima tarefa da fila para este mesmo worker
                    self.dispatch_to_worker(w_id, sock)

        except Exception:
            pass
        finally:
            self.handle_worker_failure(w_id, sock)

    def handle_worker_failure(self, w_id, sock):
        """Tolerância a Falhas: se o worker cair, suas tarefas pendentes voltam para a fila."""
        with self.lock:
            if w_id in self.workers:
                del self.workers[w_id]
            print(f"\n[ALERTA DE FALHA] {w_id} desconectou-se inesperadamente.")

            # Reatribuição das tarefas que estavam sendo executadas pelo nó caído
            tasks_to_reassign = [
                (t_id, info)
                for t_id, info in self.tasks_in_progress.items()
                if info["worker_id"] == w_id
            ]
            for t_id, info in tasks_to_reassign:
                del self.tasks_in_progress[t_id]
                self.tasks_queue.insert(0, info["task_data"])
                print(
                    f"[RECUPERAÇÃO] Tarefa #{t_id} (faixa: {info['task_data']['prefix']}) recolocada na fila."
                )

        sock.close()
        self.dispatch_pending_tasks()

    def handle_client_job(self, client_sock, msg):
        """Recebe uma requisição de quebra de hash enviada pelo cliente."""
        target_hash = msg.get("hash").lower()
        algo = msg.get("algo", "sha256").lower()
        max_len = msg.get("max_len", 4)

        print(
            f"\n[CLIENTE] Novo trabalho recebido: Hash={target_hash} | Algoritmo={algo} | MaxLen={max_len}"
        )

        with self.lock:
            self.cracked_password = None
            self.winning_worker = None
            self.job_found_event.clear()
            self.tasks_in_progress.clear()
            self.tasks_queue.clear()

            # Divide o espaço de busca por prefixos do primeiro caractere
            self.task_counter = 0
            for char in CHARSET:
                self.task_counter += 1
                self.tasks_queue.append(
                    {
                        "task_id": self.task_counter,
                        "target_hash": target_hash,
                        "algo": algo,
                        "prefix": char,
                        "max_len": max_len,
                        "charset": CHARSET,
                    }
                )

        start_time = time.time()
        self.dispatch_pending_tasks()

        # Aguarda encontrar a senha ou esgotar todas as tarefas
        while not self.job_found_event.is_set():
            with self.lock:
                if not self.tasks_queue and not self.tasks_in_progress:
                    break
            time.sleep(0.1)

        total_time = round(time.time() - start_time, 3)

        if self.cracked_password:
            resp = {
                "type": MessageType.JOB_RESULT,
                "status": "CRACKED",
                "password": self.cracked_password,
                "found_by": self.winning_worker,
                "elapsed_time": total_time,
            }
        else:
            resp = {
                "type": MessageType.JOB_RESULT,
                "status": "NOT_FOUND",
                "elapsed_time": total_time,
            }

        send_message(client_sock, resp)
        client_sock.close()

    def dispatch_pending_tasks(self):
        """Distribui tarefas da fila para workers livres."""
        with self.lock:
            busy_workers = {
                info["worker_id"] for info in self.tasks_in_progress.values()
            }
            available_workers = [
                (w_id, sock)
                for w_id, sock in self.workers.items()
                if w_id not in busy_workers
            ]

            for w_id, sock in available_workers:
                if not self.tasks_queue:
                    break
                task = self.tasks_queue.pop(0)
                self.tasks_in_progress[task["task_id"]] = {
                    "worker_id": w_id,
                    "task_data": task,
                }
                msg = {"type": MessageType.TASK_ASSIGN, "task": task}
                send_message(sock, msg)
                print(
                    f"[DISPATCH] Tarefa #{task['task_id']} (faixa: '{task['prefix']}') alocada para {w_id}."
                )

    def dispatch_to_worker(self, w_id, sock):
        """Envia a próxima tarefa para um worker que acabou de ficar ocioso."""
        with self.lock:
            if not self.tasks_queue:
                return
            task = self.tasks_queue.pop(0)
            self.tasks_in_progress[task["task_id"]] = {
                "worker_id": w_id,
                "task_data": task,
            }

        msg = {"type": MessageType.TASK_ASSIGN, "task": task}
        send_message(sock, msg)
        print(
            f"[DISPATCH] Próxima tarefa #{task['task_id']} (faixa: '{task['prefix']}') enviada para {w_id}."
        )

    def broadcast_abort(self):
        """Envia sinal de interrupção para todos os nós para cessar uso desnecessário de CPU."""
        msg = {"type": MessageType.TASK_ABORT}
        for w_id, sock in list(self.workers.items()):
            try:
                send_message(sock, msg)
            except Exception:
                pass


if __name__ == "__main__":
    master = DistributedMaster()
    master.start()
