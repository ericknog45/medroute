# MedRoute

Sistema distribuído de rastreamento e monitoramento de lotes de medicamentos termossensíveis durante o transporte.

Trabalho final da disciplina de **Sistemas Distribuídos** — Engenharia de Software, Instituto Federal de Goiás.

**Autores:** Erick Nogueira Alves, Fernanda Vitória Alves dos Santos, Geiciane Rodrigues Carvalho e Sarah Martins de Almeida.

---

## Visão geral

Sensores virtuais instalados nos caminhões enviam continuamente a temperatura e a localização de cada lote. O sistema recebe essas leituras, distribui o processamento entre várias réplicas, grava tudo em banco de dados e dispara alertas quando um lote sai da faixa segura de **2 a 8 °C**, mesmo quando partes do sistema falham.

```
                                         ┌─> worker.worker-1 ──> [worker-1] ─┐
[sensor] ──> entrada ──> [despachante] ──┼─> worker.worker-2 ──> [worker-2] ─┼──> PostgreSQL
                              ▲          └─> worker.worker-3 ──> [worker-3] ─┘
                              │                                      │
                              └──────────── heartbeats ◄─────────────┤
                                                                     ├──> alertas ──> [alertas]
                                                                     ├──> espera.*ms ──> (volta para entrada)
                                                                     └──> falhas
```

| Componente | Pasta | Função |
|---|---|---|
| Simulador de sensores | `simulator/` | Simula N caminhões enviando temperatura e posição a cada intervalo. |
| Despachante | `dispatcher/` | Algoritmo de **balanceamento de carga**: envia cada leitura ao worker menos carregado e detecta workers falhos. |
| Workers | `processing/` | Validam as leituras, gravam no PostgreSQL e publicam alertas. Implementam a **tolerância a falhas**. |
| Serviço de alertas | `alerts/` | Consome a fila `alertas` e emite avisos dos lotes em risco. |
| RabbitMQ | — | Middleware de comunicação entre os componentes. |
| PostgreSQL | — | Armazenamento das leituras. |
| Docker Swarm | `infra/` | Gerenciador de infraestrutura virtualizada (VIM). |

## Requisitos da atividade

| Requisito | Como foi atendido |
|---|---|
| **1. Middleware de comunicação** | **RabbitMQ**. Escolhido pela persistência das mensagens em filas duráveis: se o banco ou os workers ficarem indisponíveis, as leituras ficam retidas até o processamento ser restabelecido, sem perda de registros térmicos. |
| **2. VIM** | **Docker Swarm** (`infra/docker-stack.yml`): mantém o número de réplicas, recria containers que falham e permite escalar os workers. |
| **3. Algoritmo de tolerância a falhas** | Implementado em `processing/worker.py`: retentativa com intervalo exponencial, fila de falhas, distinção entre falha temporária e permanente, idempotência e reconexão automática. |
| **4. Algoritmo de balanceamento de carga** | Implementado em `dispatcher/despachante.py`: escolha do worker de menor carga com base em heartbeats, detector de falhas por timeout e redistribuição. |

Os recursos nativos do RabbitMQ e do Swarm são usados apenas como suporte (transporte, armazenamento temporário das mensagens e reinício de containers). As decisões — para qual worker enviar, quando tentar de novo, quanto esperar, quando desistir e quando considerar um worker falho — são tomadas pelo código do grupo.

## Estrutura do repositório

```
medroute/
├── alerts/          # serviço de alertas
├── dispatcher/      # despachante (balanceamento de carga)
├── infra/
│   ├── docker-compose.yml   # build das imagens e execução local
│   └── docker-stack.yml     # implantação no Docker Swarm
├── processing/      # workers (processamento e tolerância a falhas)
└── simulator/       # simulador de sensores
```

---

## Como executar

### Pré-requisitos

- Docker (Docker Desktop no Windows/macOS ou Docker Engine no Linux), versão 24 ou superior
- Git

### 1. Clonar o repositório

```
git clone https://github.com/ericknog45/medroute.git
cd medroute/infra
```

### 2. Montar as imagens

```
docker compose build
```

Isso cria as imagens `infra-sensor`, `infra-despachante`, `infra-worker` e `infra-alertas`. Repita este passo sempre que alterar o código Python.

### 3. Iniciar o Docker Swarm

```
docker swarm init
```

Se a máquina já fizer parte de um Swarm, este passo pode ser pulado (confira com `docker node ls`).

### 4. Implantar o sistema

```
docker stack deploy -c docker-stack.yml medroute
```

O aviso de que as imagens não estão em um *registry* pode ser ignorado quando o Swarm tem um único nó.

### 5. Verificar

```
docker service ls
```

Em cerca de 30 segundos, todos os serviços devem estar com as réplicas completas (`1/1`, e `3/3` para `medroute_worker`). O serviço `medroute_worker-lento` começa com `0/0` e é usado apenas nos testes.

| O que ver | Como |
|---|---|
| Painel do RabbitMQ | http://localhost:15672 (usuário `medroute`, senha `medroute123`) |
| Distribuição das leituras | `docker service logs -f medroute_despachante` |
| Processamento | `docker service logs -f medroute_worker` |
| Alertas | `docker service logs -f medroute_alertas` |
| Leituras gravadas | `docker service ps medroute_postgres` para achar o nó e, nele, `docker exec -it $(docker ps -q -f name=medroute_postgres) psql -U medroute -c "SELECT count(*) FROM leituras;"` |

### 6. Encerrar

```
docker stack rm medroute
```

Os dados do banco ficam preservados no volume `medroute_dados_postgres`.

### Atualizar o código em execução

```
docker compose build
docker service update --force medroute_worker
```

(trocando `medroute_worker` pelo serviço alterado: `medroute_sensor`, `medroute_despachante` ou `medroute_alertas`).

### Execução local sem Swarm (desenvolvimento)

```
docker compose up --build -d --scale worker=3
docker compose logs -f despachante
docker compose down
```

---

## Implantação em várias máquinas

O código não muda: os serviços se encontram pelo nome (`rabbitmq`, `postgres`) na rede *overlay* do Swarm, em qualquer nó.

1. **Publicar as imagens em um registry** (as outras máquinas precisam conseguir baixá-las). Com uma conta no Docker Hub:
   ```
   docker login
   docker tag infra-sensor <usuario>/medroute-sensor:1.0
   docker tag infra-despachante <usuario>/medroute-despachante:1.0
   docker tag infra-worker <usuario>/medroute-worker:1.0
   docker tag infra-alertas <usuario>/medroute-alertas:1.0
   docker push <usuario>/medroute-sensor:1.0
   docker push <usuario>/medroute-despachante:1.0
   docker push <usuario>/medroute-worker:1.0
   docker push <usuario>/medroute-alertas:1.0
   ```
   e trocar os campos `image:` do `docker-stack.yml` por esses nomes.
2. **Na máquina manager**, obter o comando de entrada:
   ```
   docker swarm join-token worker
   ```
3. **Em cada outra máquina** (mesma rede), executar o `docker swarm join --token ...` exibido.
4. **Liberar no firewall** as portas `2377/tcp`, `7946/tcp+udp` e `4789/udp`.
5. **Implantar** a partir do manager com `docker stack deploy -c docker-stack.yml medroute` e conferir em qual nó está cada container com `docker service ps medroute_worker` (coluna `NODE`).

---

## Algoritmos implementados

### Tolerância a falhas (`processing/worker.py`)

- **Confirmação após processamento:** o worker só confirma (`ack`) uma leitura depois de gravá-la no banco ou de encaminhá-la para nova tentativa. Se o worker cair antes disso, a leitura volta para a fila.
- **Retentativa com intervalo exponencial:** se a gravação falhar por indisponibilidade do banco, o worker não fica bloqueado. Ele conta a tentativa no cabeçalho da mensagem e a reagenda para `1s × 2ⁿ` (1, 2, 4, 8 e 16 segundos). O RabbitMQ apenas retém a mensagem pelo tempo definido e a devolve à fila `entrada`.
- **Fila de falhas:** após 5 retentativas sem sucesso, a leitura é enviada à fila `falhas`, com o motivo, o número de tentativas e o worker responsável, para análise ou reprocessamento — sem ser descartada.
- **Falha temporária × permanente:** leituras corrompidas ou incompletas vão direto para `falhas`, pois repetir não resolveria.
- **Idempotência:** cada leitura tem um identificador único (`id_leitura`) usado como chave primária, e a gravação usa `ON CONFLICT DO NOTHING`. Assim, retransmissões não geram registros duplicados.
- **Reconexão automática:** todos os serviços tentam reconectar ao RabbitMQ com espera crescente (até 30 s), o que permite subir os serviços em qualquer ordem no Swarm.

### Balanceamento de carga (`dispatcher/despachante.py`)

- **Heartbeats:** a cada 2 segundos, cada worker publica na fila `heartbeats` quantas leituras tem pendentes em sua fila própria (`worker.<nome>`).
- **Menor carga:** para cada leitura, o despachante calcula a carga estimada de cada worker vivo como *pendentes informados no último heartbeat + leituras enviadas a ele desde então*, e escolhe o de menor valor (empates são decididos por sorteio).
- **Detector de falhas:** um worker que passa mais de 6 segundos sem enviar heartbeat é considerado falho e removido do balanceamento.
- **Redistribuição:** as leituras que ficaram na fila de um worker falho são retiradas e reenviadas aos workers ativos.
- **Reintegração:** quando o heartbeat volta, o worker retorna automaticamente ao balanceamento.
- **Estado reconstruível:** o despachante mantém o estado só em memória. Se ele reiniciar, as leituras aguardam na fila `entrada` e o estado é reconstruído em cerca de 2 segundos a partir dos heartbeats.

---

## Cenários de teste

| Cenário | Como reproduzir | Resultado esperado |
|---|---|---|
| Queda curta do banco | `docker service scale medroute_postgres=0`, aguardar ~10 s, `docker service scale medroute_postgres=1` | Logs de "Tentativa N falhou… nova tentativa em Ns"; leituras gravadas depois com "(tentativa N)"; fila `falhas` vazia. |
| Queda longa do banco | O mesmo, aguardando mais de 1 minuto | Leituras que esgotam as tentativas aparecem na fila `falhas` com `motivo: banco indisponível`. |
| Leitura corrompida | No painel do RabbitMQ, publicar `abc` na fila `entrada` | Vai direto para `falhas` com `motivo: leitura inválida` e `tentativa: 0`. |
| Worker lento | `docker service scale medroute_worker-lento=1` (com `INTERVALO` de 1 s no sensor) | O despachante envia ao worker lento apenas o que ele consegue processar. |
| Worker travado | `docker ps -f name=medroute_worker.2` e `docker pause <id>`; depois `docker unpause <id>` | "FALHA DETECTADA" em ~6 s, leituras redistribuídas e, ao despausar, "voltou a responder". |
| Container morto | `docker kill <id de um worker>` | O Swarm cria um substituto em poucos segundos (`docker service ps medroute_worker`). |
| Reinício do despachante | `docker service update --force medroute_despachante` | Leituras aguardam em `entrada`; os workers são registrados de novo em ~2 s. |

Distribuição das leituras gravadas nos últimos 2 minutos, por worker:

```sql
SELECT processado_por, count(*)
FROM leituras
WHERE gravado_em > now() - interval '2 minutes'
GROUP BY processado_por;
```

**Resultado de referência (worker lento):** com 5 leituras/s e um dos 4 workers 2 s mais lento, o despachante enviou a ele 9,9% das leituras (59 de 595 em 2 minutos) — praticamente sua capacidade de ~0,5 leitura/s — contra 25% em uma divisão igual.

---

## Configuração

| Variável | Serviço | Padrão | Descrição |
|---|---|---|---|
| `INTERVALO` | sensor | `5` | Segundos entre cada rodada de leituras (o stack usa `1`). |
| `N_VEICULOS` | sensor | `5` | Quantidade de caminhões simulados. |
| `ATRASO_MS` | worker | `0` | Atraso artificial por leitura, para simular um worker lento. |
| `TIMEOUT_HEARTBEAT` | despachante | `6` | Segundos sem heartbeat até um worker ser considerado falho. |
| `INTERVALO_REPETICAO` | alertas | `30` | Segundos mínimos entre avisos repetidos do mesmo lote. |
| `RABBITMQ_HOST` / `POSTGRES_HOST` | todos | `localhost` | Endereço do RabbitMQ / PostgreSQL. |

## Limitações conhecidas

- O RabbitMQ e o PostgreSQL rodam em instância única. Uma evolução natural é um cluster RabbitMQ com *quorum queues* e replicação do banco.
- O despachante é uma instância única; em caso de falha, o Swarm o recria e ele se recupera em segundos, mas as leituras ficam paradas nesse intervalo.
- A ordem das leituras de um mesmo veículo não é garantida entre workers diferentes.
- As credenciais estão fixas nos arquivos de configuração por se tratar de um projeto acadêmico.
