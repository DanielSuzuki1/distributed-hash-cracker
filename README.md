# Quebrador Distribuído de Hashes Criptográficos (Distributed Hash Cracker)

**Universidade Tecnológica Federal do Paraná (UTFPR)**  
**Câmpus Campo Mourão**  
**Departamento Acadêmico de Computação (DACOM)**  
**Disciplina:** Sistemas Distribuídos — OPT021
**Docente:** Prof. Dr. Rodrigo Campiolo  
**Discente:** Daniel Suzuki Naves

---

## 1. Descrição do Projeto

O **Distributed Hash Cracker** é uma aplicação distribuída de processamento paralelo projetada sob o paradigma **Master-Worker (Coordenador-Trabalhadores)** sobre **Sockets TCP nativos**. O sistema tem como objetivo a quebra de hashes criptográficos (como SHA-256 e MD5) através de busca exaustiva distribuída de forma eficiente e tolerante a falhas.

O projeto foi concebido para materializar na prática os pilares essenciais da disciplina de Sistemas Distribuídos:

- **Comunicação entre Processos (IPC):** Sockets TCP orientados a fluxo com mensagens estruturadas em JSON delimitadas por quebra de linha (`\n`), prevenindo anomalias de fragmentação na rede.
- **Processamento Concorrente e Paralelo:** Particionamento balanceado do espaço de busca em fatias computacionais (_chunks_) distribuídas sob demanda entre múltiplos processos trabalhadores.
- **Tolerância a Falhas Dinâmica:** Detecção ativa de desconexão inesperada de nós trabalhadores e reatribuição transparente de tarefas órfãs, sem perda de progresso nem corrupção do estado global.
- **Coordenação e Consistência:** Mecanismo de interrupção cooperativa (_abort broadcast_) para cessar o consumo desnecessário de CPU nos nós ativos assim que a solução é encontrada.

---

## 2. Arquitetura do Sistema

A arquitetura adota topologia em estrela hierárquica e desacoplada:

```text
                  ┌────────────────────────┐
                  │      Cliente CLI       │
                  └───────────┬────────────┘
                              │
                    (SUBMIT_JOB / TCP 5050)
                              │
                              ▼
                  ┌────────────────────────┐
                  │    Servidor Master     │
                  │   (Coordenador Central)│
                  │  - Fila de Tarefas     │
                  │  - Monitor de Falhas   │
                  │  - Despachante Dinâmico│
                  └─────┬───────┬───────┬──┘
                        │       │       │
        ┌───────────────┘       │       └───────────────┐
  (TASK_ASSIGN / TCP)    (TASK_ASSIGN / TCP)    (TASK_ASSIGN / TCP)
        │                       │                       │
        ▼                       ▼                       ▼
┌───────────────┐       ┌───────────────┐       ┌───────────────┐
│   Worker 1    │       │   Worker 2    │       │   Worker N    │
│  (Hash Engine)│       │  (Hash Engine)│       │  (Hash Engine)│
└───────────────┘       └───────────────┘       └───────────────┘
```

### Componentes e Responsabilidades:

1. **Cliente (`client.py`):**
   - Interface de linha de comando que coleta os parâmetros do usuário (hash, algoritmo, tamanho máximo);
   - Conecta-se ao Master via TCP, despacha a tarefa de quebra e aguarda o resultado;
   - Apresenta o resultado formatado com métricas precisas de tempo e identificação do nó vencedor.

2. **Master / Coordenador (`master.py`):**
   - Nó central multithreaded que gerencia o ciclo de vida do cluster;
   - Registra e cataloga nós _Workers_ ativos;
   - Fatieia o espaço de busca em lotes independentes usando prefixos de caracteres (`a-z`, `0-9`);
   - Gerencia a fila de tarefas pendentes e atribui dinamicamente fatias aos nós ociosos (_work stealing / dynamic pull_);
   - Monitora o estado de saúde dos sockets, detectando falhas e recuperando tarefas incompletas;
   - Notifica o cliente final e transmite sinal de cancelamento (`TASK_ABORT`) para evitar desperdício de CPU.

3. **Workers (`worker.py`):**
   - Nós computacionais puros que operam em loop contínuo;
   - Conectam-se ao Master, recebem faixas de trabalho e iteram sobre o espaço de busca computando os hashes com a biblioteca `hashlib`;
   - Monitoram de forma concorrente sinais de cancelamento assíncrono disparados pelo Master.

---

## 3. Interface de Serviço e Protocolo de Comunicação

A camada de aplicação utiliza troca de mensagens em formato JSON sobre conexões TCP orientadas a fluxo. Cada mensagem é finalizada com um caractere de quebra de linha (`\n`), assegurando o correto enquadramento e delimitação dos pacotes.

### 3.1 Catálogo de Mensagens

| Tipo de Mensagem  | Emissor | Receptor | Finalidade                                                                  |
| :---------------- | :-----: | :------: | :-------------------------------------------------------------------------- |
| `REGISTER_WORKER` | Worker  |  Master  | Solicita ingresso do nó trabalhador no cluster                              |
| `REGISTER_OK`     | Master  |  Worker  | Confirmação de registro com atribuição de identificador único (`worker-id`) |
| `SUBMIT_JOB`      | Cliente |  Master  | Submissão de novo trabalho contendo hash alvo, algoritmo e tamanho máximo   |
| `TASK_ASSIGN`     | Master  |  Worker  | Delegação de uma fatia de busca (prefixo e intervalo de comprimento)        |
| `TASK_SUCCESS`    | Worker  |  Master  | Notificação de que o hash foi decifrado com sucesso pelo nó                 |
| `TASK_EXHAUSTED`  | Worker  |  Master  | Notificação de que a fatia atribuída foi esgotada sem correspondência       |
| `TASK_ABORT`      | Master  |  Worker  | Ordem de cancelamento imediato de tarefas em andamento                      |
| `JOB_RESULT`      | Master  | Cliente  | Envio da resposta final (sucesso/falha, senha, tempo total e nó vencedor)   |

### 3.2 Estrutura dos Payloads JSON

- **Submissão do Trabalho (`Cliente -> Master`):**

```json
{
  "type": "SUBMIT_JOB",
  "hash": "941b7ecd47e5a3d6066847def67a662f539afe44c5bdf95d962f9dc785dd96f3",
  "algo": "sha256",
  "max_len": 4
}
```

- **Atribuição de Tarefa (`Master -> Worker`):**

```json
{
  "type": "TASK_ASSIGN",
  "task": {
    "task_id": 21,
    "target_hash": "941b7ecd47e5a3d6066847def67a662f539afe44c5bdf95d962f9dc785dd96f3",
    "algo": "sha256",
    "prefix": "u",
    "max_len": 4,
    "charset": "abcdefghijklmnopqrstuvwxyz0123456789"
  }
}
```

- **Notificação de Sucesso (`Worker -> Master`):**

```json
{
  "type": "TASK_SUCCESS",
  "task_id": 21,
  "password": "utf8"
}
```

- **Resposta Final (`Master -> Cliente`):**

```json
{
  "type": "JOB_RESULT",
  "status": "CRACKED",
  "password": "utf8",
  "found_by": "worker-2",
  "elapsed_time": 0.312
}
```

---

## 4. Fluxos Principais do Sistema

### Fluxo 1: Registro e Execução Concorrente

1. O `master.py` é iniciado e abre o socket servidor na porta TCP `5050`.
2. Múltiplos nós `worker.py` conectam-se enviando `REGISTER_WORKER`. O Master responde com `REGISTER_OK` e registra o socket em sua tabela de nós ativos.
3. O `client.py` submete um `SUBMIT_JOB`.
4. O Master particiona a busca em 36 tarefas (uma para cada prefixo alfanumérico) e despacha as primeiras tarefas para os workers ociosos (`TASK_ASSIGN`).
5. À medida que um worker esgota sua fatia (`TASK_EXHAUSTED`), o Master imediatamente lhe entrega a próxima tarefa pendente da fila (_pull dinâmico_).
6. Assim que um worker encontra a senha (`TASK_SUCCESS`), o Master transmite `TASK_ABORT` a todos os nós do cluster e devolve `JOB_RESULT` ao Cliente.

### Fluxo 2: Tolerância a Falhas Dinâmica

1. Um worker em execução sofre uma falha abrupta (queda de processo, perda de conexão ou interrupção intencional com `SIGINT / Ctrl+C`).
2. A thread dedicada àquele worker no Master detecta o encerramento do socket TCP (`recv` retornando vazio/exceção).
3. O método `handle_worker_failure()` é disparado:
   - Remove o nó caído da lista de trabalhadores ativos;
   - Identifica quais tarefas estavam alocadas para aquele nó no dicionário `tasks_in_progress`;
   - Reinsere as tarefas órfãs no início da `tasks_queue`;
   - Registra a mensagem de alerta e recuperação no terminal;
   - Reatribui imediatamente a tarefa para outro worker saudável ativo, garantindo que nenhuma faixa do espaço de busca seja perdida.

---

## 5. Tecnologias Utilizadas e Decisões de Projeto

- **Linguagem:** Python 3 (versão 3.8 ou superior).
- **Módulos Nativos:** Utilização exclusiva da biblioteca padrão do Python, garantindo portabilidade entre sistemas operacionais (Linux, macOS e Windows) sem dependências externas:
  - `socket`: Comunicação de rede TCP/IP de baixo nível.
  - `threading`: Concorrência no Master para atendimento simultâneo de conexões e sincronização via primitivas (`Lock`, `Event`).
  - `hashlib`: Computação criptográfica otimizada em C (SHA-256, MD5, SHA-1).
  - `json`: Serialização padronizada e legível de mensagens.
  - `itertools`: Geração combinatória eficiente em memória para o espaço de busca.

---

## 6. Instruções de Execução

### Pré-requisitos

Certifique-se de possuir o Python 3 instalado:

```bash
python3 --version
```

### Passo 1: Inicializar o Coordenador (Master)

Abra um terminal e execute:

```bash
python3 master.py
```

_Saída esperada:_ `[MASTER] Servidor Coordenador ativo em 0.0.0.0:5050`

### Passo 2: Inicializar os Trabalhadores (Workers)

Abra dois ou mais terminais adicionais e inicie nós de processamento:

```bash
# Terminal 2 (Worker 1)
python3 worker.py

# Terminal 3 (Worker 2)
python3 worker.py
```

_Saída esperada:_ `[worker-1] Conectado ao Master com sucesso!`

### Passo 3: Executar Testes com o Cliente (Client)

Em outro terminal, envie as requisições de teste:

- **Teste 1 — Senha de 2 caracteres (`sd` em SHA-256):**

```bash
python3 client.py --hash 03042cf8100db386818cee4ff0f2972431a62ed78edbd09ac08accfabbefd818 --algo sha256 --max-len 3
```

- **Teste 2 — Senha de 3 caracteres (`utf` em MD5):**

```bash
python3 client.py --hash a7f38035beaefe30a11d6f601051230f --algo md5 --max-len 3
```

- **Teste 3 — Demonstração de Paralelismo e Velocidade (`utf8` em SHA-256):**

```bash
python3 client.py --hash 941b7ecd47e5a3d6066847def67a662f539afe44c5bdf95d962f9dc785dd96f3 --algo sha256 --max-len 4
```

- **Teste 4 — Demonstração de Tolerância a Falhas (`utfpr` em SHA-256):**
  Dispare a execução e, nos primeiros segundos, interrompa um dos workers com `Ctrl+C`:

```bash
python3 client.py --hash bf76d91df02404aa7f5a09f0ceb21196ff8f043694ec60d3efac67cf84bd81a5 --algo sha256 --max-len 5
```

_Observe no terminal do Master o log de alerta de falha, a recuperação da tarefa órfã e o nó remanescente concluindo a quebra com sucesso._

---

## 7. Vídeo de Demonstração

- **Link da Apresentação:** [Adicionar Link do Vídeo Aqui - YouTube / Google Drive]
- **Duração:** ~10 minutos
- **Estrutura da Apresentação:**
  1. Apresentação da arquitetura e especificação do protocolo JSON/TCP;
  2. Demonstração da documentação e modularização do código-fonte;
  3. Execução concorrente com múltiplos nós em tempo real;
  4. Simulação prática de falha de nó e recuperação dinâmica pelo Coordenador.
