# Calango Agro — Atividade 03

**Autor:** Christiano Henrique Carrilho Lopes da Silva

**Código de pessoa:** 1691353

**Matrícula:** 262987

Pipeline de monitoramento climático do seguro paramétrico da Calango Agro, orquestrado com Prefect 3.7.6 em Docker. Todo dia às 06:00 (America/Sao_Paulo), a coleta consulta o Open-Meteo e o OpenWeatherMap para cada município da carteira, em paralelo, e marca como suspeitos os municípios em que as duas fontes discordam. Quando a coleta termina com sucesso, uma Automation dispara a indenização, que decide para cada apólice entre indenização, alerta, conferência manual ou nenhum acionamento. O resultado de cada dia fica gravado num banco Postgres para auditoria.

A base é a Parte 2 do laboratório do Encontro 05 (server com Postgres e workers num work pool, código dentro da imagem), com os exemplos de Blocks, paralelismo e Automation da Parte 1. A carteira fornecida contém 40 apólices em 20 municípios de Minas Gerais.

## Estrutura do repositório

| Caminho | Conteúdo |
| --- | --- |
| `prefect-scheduler/docker-compose.scheduler.yml` | Postgres, Prefect server e os serviços de inicialização |
| `prefect-scheduler/init/` | Criação do banco `calango`, schema de auditoria e Secret Block `calango-db` |
| `prefect-scheduler/.env.example` | Modelo das credenciais locais (o `.env` não é versionado) |
| `prefect-workers/flows/` | Flows `coleta` e `indenizacao` e o acesso ao banco (`banco.py`) |
| `prefect-workers/Dockerfile.worker`, `docker-compose.worker.yml` | Imagem e containers dos workers, com o código e a carteira dentro da imagem |
| `prefect-workers/deploy.py` | Deployments, agendamento das 06:00 e Automation |
| `prefect-workers/carteira.csv` | Carteira de apólices fornecida |
| `prefect-workers/simulacao/` | Simulação controlada de alerta e falha parcial |
| `prefect-workers/tests/` | Testes unitários das regras de decisão |
| `evidencias.pdf` | Prints da execução pedidos no enunciado |

## Como executar

Use Docker com Compose e a porta 4200 livre. Execute os comandos na raiz do projeto. Na primeira execução, copie as configurações locais e troque a senha do banco da aplicação (`CALANGO_DB_PASSWORD`, só letras e números).

```sh
cp prefect-scheduler/.env.example prefect-scheduler/.env
docker compose -f prefect-scheduler/docker-compose.scheduler.yml up -d
docker compose -f prefect-scheduler/docker-compose.scheduler.yml logs prefect-init calango-db-init
```

O `prefect-init` cria o work pool `calango` e o Secret Block `calango-db`, com a conexão do banco da aplicação. O `calango-db-init` cria o usuário e o banco `calango` e aplica o schema de auditoria. Os dois terminam com `Exited (0)` e podem rodar de novo sem perder dados.

No [Prefect](http://localhost:4200), abra **Blocks → Create Block → Secret**. Crie o bloco `openweathermap` com sua chave ativa do OpenWeatherMap. Guarde a chave somente nesse bloco. Uma chave recém-criada pode levar algumas horas para ser ativada; até lá, a coleta falha com `OpenWeatherMap HTTP 401`.

```sh
docker compose -f prefect-workers/docker-compose.worker.yml up -d --build --scale prefect-worker=3
docker compose -f prefect-workers/docker-compose.worker.yml exec prefect-worker python deploy.py
```

Repita os dois últimos comandos se alterar o código ou a carteira. O Dockerfile copia ambos para a imagem.

Em **Work Pools → calango**, confira os workers online. Em **Deployments**, execute **coleta-diaria → Run → Quick run** ou use o terminal.

```sh
docker compose -f prefect-workers/docker-compose.worker.yml exec prefect-worker prefect deployment run coleta/coleta-diaria
```

Acompanhe as duas execuções em **Runs**. Em **Automations**, confira a regra “Indenizar após coleta concluída”. Para testar a falha, substitua temporariamente o valor do Secret por um valor inválido, rode a coleta e aguarde as tentativas. Confira o estado Failed e a ausência de uma nova indenização. Restaure a chave antes da próxima coleta.

Para consultar o resultado gravado de um dia:

```sh
docker exec -it calango-postgres psql -U calango -d calango \
  -c "SELECT * FROM auditoria WHERE data_referencia = (now() AT TIME ZONE 'America/Sao_Paulo')::date ORDER BY apolice"
```

Para parar, mantenha o volume do Postgres e desligue os workers primeiro.

```sh
docker compose -f prefect-workers/docker-compose.worker.yml down
docker compose -f prefect-scheduler/docker-compose.scheduler.yml down
```

### Simulação controlada: alerta e falha parcial

Nas coletas com a carteira oficial (15 a 17/12/2026), nenhuma apólice caiu na faixa de alerta: os municípios com previsão abaixo de 5 mm já estavam abaixo do limite e geraram indenização. Também não houve falha parcial, só 0% ou 100%. Para demonstrar as duas regras, a pasta `prefect-workers/simulacao/` traz uma carteira de simulação, um override do Compose e um script que calibra os limites.

**O que é e o que não é.** Não é um ambiente separado: a simulação usa o mesmo server, o mesmo banco, os mesmos workers e o mesmo código. Os dados climáticos são reais, consultados nas APIs na hora. Só a carteira muda: o override monta `carteira-simulacao.csv` por cima da oficial dentro dos workers, sem alterar a imagem, e o último comando volta à carteira oficial. Os resultados da simulação ficam no banco `calango` como os de qualquer coleta: a coleta tem 24 municípios em vez de 20 e as apólices de teste começam com `TST-`.

`carteira-simulacao.csv` repete as 40 apólices oficiais e acrescenta até quatro:

| Apólice | Município | Objetivo |
| --- | --- | --- |
| TST-0001 a TST-0003 | Municípios do norte de MG fora da carteira, com previsão de 7 dias abaixo de 5 mm | Limite calibrado para o acumulado do dia ficar entre o limite e 1,2 × limite: alerta. São até três porque um município suspeito vai para conferência manual, não para alerta |
| TST-0004 | Coordenada 999, 999 | O Open-Meteo responde HTTP 400. Uma falha em 24 municípios (4,2%) não interrompe a coleta e a apólice vai para conferência manual |

Os limites dependem do clima do dia. O arquivo versionado foi calibrado em 17/12/2026, data das evidências. Para repetir em outro dia, gere a carteira de novo com `calibrar.py` (passo 1), com os workers ainda na carteira oficial. O script mostra os alertas esperados e avisa se nenhum candidato tiver previsão abaixo de 5 mm.

```sh
# 1. calibrar os limites para o clima de hoje (workers na carteira oficial)
docker compose -f prefect-workers/docker-compose.worker.yml exec -T prefect-worker python - < prefect-workers/simulacao/calibrar.py > carteira-nova.csv \
  && mv carteira-nova.csv prefect-workers/simulacao/carteira-simulacao.csv
# 2. trocar a carteira dos workers pela de simulação e rodar a coleta
docker compose -f prefect-workers/docker-compose.worker.yml -f prefect-workers/simulacao/docker-compose.simulacao.yml up -d --scale prefect-worker=3
docker compose -f prefect-workers/docker-compose.worker.yml exec prefect-worker prefect deployment run coleta/coleta-diaria
# 3. depois da indenização, voltar à carteira oficial
docker compose -f prefect-workers/docker-compose.worker.yml up -d --scale prefect-worker=3
```

Confira em **Runs** a coleta Completed com 1 falha em 24 e, no log da indenização disparada, a linha `alerta:` com as apólices `TST-`. No banco:

```sh
docker exec -it calango-postgres psql -U calango -d calango \
  -c "SELECT apolice, municipio, limite_mm, acumulado_mm, previsao_mm, situacao, decisao FROM auditoria WHERE apolice LIKE 'TST-%' ORDER BY data_referencia DESC, apolice"
```

### Testes unitários

`prefect-workers/tests/test_decidir.py` cobre as regras de decisão por apólice (tarefas 6, 7 e 8): a precedência da conferência manual para municípios suspeitos ou com falha, as bordas da indenização (acumulado < limite), as duas bordas do alerta (limite e 1,2 × limite), a previsão estritamente abaixo de 5 mm e casos reais em que a aritmética em `float` erraria e a em `Decimal` acerta. Os testes chamam `decidir.fn`, a função por trás do `@task`, e não precisam de servidor, banco nem rede.

Rodam na imagem dos workers, que já tem Prefect e psycopg. O pytest vem de `requirements-dev.txt` e não entra na imagem de produção:

```sh
docker run --rm -v "$PWD/prefect-workers:/src" -w /src calango-workers-prefect-worker \
  sh -c "pip install -q -r requirements-dev.txt && pytest -v"
```

A pasta `tests/` tem os testes unitários; a pasta `simulacao/` tem a simulação controlada, descrita acima.

## Arquitetura

O Prefect 3.7.6 usa Postgres para guardar seus metadados. Dois serviços de inicialização criam o work pool do tipo process, o Secret Block `calango-db` e o banco `calango`. Os workers (três, no exemplo) consultam esse pool na rede Docker do servidor. Cada execução de flow fica a cargo de um worker, e as tasks de captura de uma coleta rodam em paralelo dentro dele.

O deploy agenda a coleta às 06h de São Paulo (`America/Sao_Paulo`). O Open-Meteo fornece a chuva dos 30 dias anteriores, a previsão de hoje até o sexto dia seguinte e a temperatura atual. O OpenWeatherMap fornece a segunda temperatura em graus Celsius.

A Automation criada por `deploy.py` reage ao estado Completed do deployment de coleta. Ela passa apenas o identificador da coleta (`coleta_id`) para o deployment de indenização, que não tem agenda própria. A coleta grava as medições no banco `calango`; a indenização lê por esse identificador e grava as decisões no mesmo banco.

```mermaid
flowchart LR
    OM["API Open-Meteo<br/>chuva 30 dias + previsão 7 dias<br/>temperatura atual"]
    OWM["API OpenWeatherMap<br/>temperatura atual"]

    subgraph WRK["prefect-workers (Docker, N réplicas, poll no work pool calango)"]
        CO["flow coleta<br/>1 task por município (.submit)"]
        IN["flow indenizacao"]
    end

    subgraph SCH["prefect-scheduler (Docker)"]
        SRV["prefect-server<br/>API · UI · agenda 06:00 America/Sao_Paulo<br/>Automation · Secret Blocks"]
        DBP[("postgres: banco do Prefect<br/>deployments · runs · blocks")]
        DBC[("postgres: banco calango<br/>coletas · coleta_municipios<br/>decisoes · view auditoria")]
        INIT["prefect-init · calango-db-init (one-shot)<br/>work pool, Secret, banco e schema"]
    end

    OM -- "HTTP" --> CO
    OWM -- "HTTP (chave do Secret)" --> CO
    CO -- "grava medições" --> DBC
    CO -. "Completed: a Automation dispara<br/>indenizacao(coleta_id)" .-> SRV
    SRV -.-> IN
    IN -- "lê medições,<br/>grava decisões" --> DBC
    SRV --- DBP
    INIT -.-> DBC
```

Linhas contínuas indicam o sentido dos dados (a coleta consulta as APIs e recebe as medições); tracejadas são eventos e inicialização. A coleta e a indenização nunca se chamam: o servidor dispara a indenização pelo evento Completed e passa só o `coleta_id`.

### Decisão: onde guardar o resultado de cada dia

**Contexto.** O enunciado exige que o resultado do dia (os dados por município e a decisão por apólice) fique gravado, identificado pela data e acessível a qualquer worker, porque a coleta e a indenização podem rodar em containers diferentes. Entre os dois flows só trafegam dados pequenos, e as Variables do Prefect aceitam no máximo 5.000 caracteres. A diretoria também pediu uma solução que não dependa de uma única máquina.

**Opções avaliadas.**

| Opção | Por que não (ou por que sim) |
| --- | --- |
| Arquivos num volume local (`dados/`) | É o padrão da Parte 1 do laboratório, que avisa: “funciona porque, nesta parte, tudo roda na mesma máquina”. Um bind mount só é compartilhado entre containers do mesmo host. |
| Variables do Prefect | O resultado não cabe: em JSON compacto, a coleta de 20 municípios já ocupa cerca de 3.800 caracteres e as decisões de 40 apólices, cerca de 10.000. Com os 400 municípios previstos, a coleta passaria de 70.000, muito acima do limite de 5.000. |
| Redis | Funciona pela rede, mas guarda os dados em memória e a durabilidade depende de configuração. Auditoria pede um registro durável e consultável. Na Atividade 02 o Redis era o broker do Celery, papel que aqui o work pool já cumpre. |
| Armazenamento de objetos (MinIO/S3) | Atende, mas acrescenta um serviço e deixa a consulta de auditoria em arquivos. |
| **Postgres, banco `calango`** | **Escolhido.** O Postgres já roda no scheduler. É durável, acessível por qualquer worker da rede e permite responder a uma contestação com uma consulta SQL. Segue o padrão da Atividade 02, em que os dados capturados ficavam num banco `calango`. |

**Decisão.** O resultado de cada dia vai para o banco `calango`, no mesmo Postgres do scheduler, com usuário próprio e separado das tabelas do Prefect. Os workers não usam volume: conectam pela rede com a URL guardada no Secret Block `calango-db`, criado pelo `prefect-init` a partir do `.env`, que fica fora do repositório.

| Tabela | Conteúdo |
| --- | --- |
| `coletas` | Uma linha por coleta: `coleta_id` (o `flow_run.id`), `data_referencia` em São Paulo, municípios, falhas e se terminou dentro do limite de 20% |
| `coleta_municipios` | As medições de cada município em JSON (temperaturas, acumulado, previsão, situação e a série diária de chuva dos 37 dias) ou o motivo da falha |
| `decisoes` | A decisão e o valor de cada apólice, com a linha da carteira usada |
| `auditoria` (view) | Uma linha por apólice com a decisão e os dados climáticos que a sustentaram |

A coleta grava antes de decidir o próprio estado. Por isso coletas com mais de 20% de falhas também ficam registradas (`concluida = false`), sem decisões associadas.

**Consequências.**

- Coleta e indenização podem rodar em qualquer worker, em qualquer máquina que alcance o Postgres.
- Uma contestação se responde com uma consulta: `SELECT * FROM auditoria WHERE apolice = 'AGR-0017' AND data_referencia = '2026-12-17'`.
- O schema é idempotente (`prefect-scheduler/init/schema.sql`) e versionado no repositório.
- O banco da aplicação divide a instância com o banco do Prefect. Para o piloto isso basta. Em produção, o banco `calango` iria para uma instância gerenciada, com backup, sem mudança no código além da URL no Secret Block.

## Decisões para os problemas da Calango

| Problema | Decisão e motivo |
| --- | --- |
| Consultas demoradas | Agrupar por município e enviar as tarefas com `.submit()` antes de aguardar os resultados permite consultas paralelas sem repetir a captura por apólice. Para os 400 municípios, a taxa de chamadas ao OpenWeatherMap precisa ser limitada (ver Limitações conhecidas). |
| Um erro interrompe tudo | Cada captura tem duas novas tentativas. Uma falha persistente fica registrada, com o motivo. Até 4 falhas em 20 permitem continuar. A partir de 5, a coleta falha e impede a indenização automática. |
| Notebook desligado | O agendamento fica no servidor e qualquer worker online pode executar o flow. Os dados ficam no Postgres, e não no disco de um worker. O host do scheduler precisa estar ligado para executar no horário. |
| Pagamento indevido | Diferença de temperatura superior a 3 °C torna o município suspeito. Suspeitas e falhas vão para conferência manual antes de avaliar valores. |
| Falta de prova | O banco `calango` registra, por data e coleta, as medições de cada município (incluindo a chuva dia a dia que formou os totais) e a decisão de cada apólice com os dados contratuais. A view `auditoria` mostra numa consulta quais dados sustentaram cada decisão. |
| Chave exposta | A task lê a chave do Secret Block. Erros do OpenWeatherMap são tratados sem imprimir a URL da requisição. A senha do banco também fica num Secret Block e no `.env`, fora do repositório. |

## Regras de decisão

Na coleta, o município fica suspeito quando a temperatura atual das duas fontes difere em mais de 3 °C. Na indenização, cada apólice recebe uma única decisão, avaliada nesta ordem:

1. Município suspeito ou com falha: **conferência manual**, sem indenização nem alerta.
2. Chuva acumulada nos 30 dias anteriores abaixo do limite: **indenização** igual ao valor segurado multiplicado pelo fator.
3. Acumulado do limite até 120% dele, incluindo os extremos, e previsão de 7 dias inferior a 5 mm: **alerta**.
4. Demais casos: **sem acionamento**.

Os cálculos usam `Decimal`, para que as bordas e os valores em reais não sofram erro de arredondamento. Os logs mostram as quantidades e as apólices de cada grupo.

## Limitações conhecidas e próximos passos

| Ponto | Situação no piloto | Próximo passo |
| --- | --- | --- |
| Limite de requisições do OpenWeatherMap | O plano gratuito permite 60 chamadas por minuto e 1.000.000 por mês; acima disso a API responde HTTP 429. Com 20 municípios a coleta faz 20 chamadas e fica longe do limite. Com os 400 municípios da próxima safra, as capturas paralelas disparariam centenas de chamadas no mesmo minuto: as excedentes falhariam e as duas novas tentativas, 10 s depois, cairiam no mesmo minuto. A coleta passaria de 20% de falhas e terminaria em Failed. O volume mensal (cerca de 12.000 chamadas) não é problema. | Limitar a taxa com um limite global de concorrência do Prefect (`rate_limit`, por exemplo 50 chamadas por minuto) antes da chamada ao OpenWeatherMap, e usar novas tentativas com espera crescente para o HTTP 429. Alternativa: plano pago com limite maior. A coleta levaria cerca de 8 minutos, folga suficiente para uma execução diária. |
| Estação com pluviômetro defeituoso | A conferência compara só a temperatura das duas fontes, como pede o enunciado. Uma estação que registra 0 mm de chuva com o termômetro funcionando não fica suspeita e gera indenização (há um teste unitário que documenta esse comportamento). | Conferir também a chuva com uma segunda fonte, ou mandar para conferência manual acumulados muito abaixo da média histórica do município. |
| Novas tentativas em erro permanente | Uma chave inválida (HTTP 401) também passa pelas duas novas tentativas, cerca de 20 s a mais num dia de falha. Decisão consciente: é inofensivo e mantém as novas tentativas visíveis nas evidências. | Usar `retry_condition_fn` para não repetir erros 4xx, exceto 429. |
| URL do Open-Meteo nos logs | O erro do Open-Meteo vem de `raise_for_status()` e mostra a URL da requisição. Ela não tem chave; a chamada ao OpenWeatherMap, que tem, trata o erro sem a URL. | Tratar os dois erros da mesma forma. |
| Banco compartilhado | O banco `calango` divide a instância do Postgres com o Prefect, e as execuções da simulação controlada ficam no mesmo banco, identificadas pelo prefixo `TST-`. | Instância gerenciada com backup para o banco da aplicação e um ambiente separado para testes. |
| Testes automatizados | As regras de decisão têm testes unitários (`tests/test_decidir.py`). A coleta, a gravação no banco e a Automation foram validadas com execuções reais, registradas em `evidencias.pdf`. | Testes da coleta com as APIs simuladas e do acesso ao banco com um Postgres de teste. |
