# Calango Agro — Atividade 03

Adaptação da Parte 2 do Encontro 05 e dos exemplos de Blocks, paralelismo e Automation da Parte 1. A carteira fornecida contém 40 apólices em 20 municípios de Minas Gerais.

## Como executar

Use Docker com Compose e a porta 4200 livre. Execute os comandos na raiz do projeto. Na primeira execução, copie as configurações locais do Postgres.

```sh
cp prefect-scheduler/.env.example prefect-scheduler/.env
docker compose -f prefect-scheduler/docker-compose.scheduler.yml up -d
docker compose -f prefect-scheduler/docker-compose.scheduler.yml logs prefect-init
```

Aguarde a criação do work pool `calango`. No [Prefect](http://localhost:4200), abra **Blocks → Create Block → Secret**. Crie o bloco `openweathermap` com sua chave ativa do OpenWeatherMap. Guarde a chave somente nesse bloco.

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

Para parar, mantenha o volume do Postgres e desligue os workers primeiro.

```sh
docker compose -f prefect-workers/docker-compose.worker.yml down
docker compose -f prefect-scheduler/docker-compose.scheduler.yml down
```

## Arquitetura

O Prefect 3.7.6 usa Postgres para guardar seus metadados. O serviço de inicialização cria o work pool do tipo process. Três workers consultam esse pool na rede Docker do servidor. Cada execução de flow fica a cargo de um worker.

O deploy agenda a coleta às 06h de São Paulo (`America/Sao_Paulo`). O Open-Meteo fornece a chuva dos 30 dias anteriores, a previsão de hoje até o sexto dia seguinte e a temperatura atual. O OpenWeatherMap fornece a segunda temperatura em graus Celsius.

A Automation criada por `deploy.py` reage ao estado Completed do deployment de coleta. Ela passa apenas o identificador da execução para o deployment de indenização, que não tem agenda própria. Os dois flows acessam a pasta compartilhada `dados/AAAA-MM-DD/<id da coleta>/` pelo caminho `/opt/prefect/dados` nos containers do mesmo host Docker.

## Decisões para os problemas da Calango

| Problema | Decisão e motivo |
|---|---|
| Consultas demoradas | Agrupar por município e enviar as tarefas com `.submit()` antes de aguardar os resultados permite consultas paralelas sem repetir a captura por apólice. |
| Um erro interrompe tudo | Cada captura tem duas novas tentativas. Uma falha persistente fica registrada. Até 4 falhas em 20 permitem continuar. A partir de 5, a coleta falha e impede a indenização automática. |
| Notebook desligado | O agendamento fica no servidor e qualquer worker online pode executar o flow. O host Docker precisa estar ligado para executar no horário. |
| Pagamento indevido | Diferença de temperatura superior a 3 °C torna o município suspeito. Suspeitas e falhas vão para conferência manual antes de avaliar valores. |
| Falta de prova | `coleta.json` registra as medições por município ou a falha. `indenizacoes.json` registra os dados contratuais, a decisão e o valor de cada apólice. O identificador separa execuções do mesmo dia. |
| Chave exposta | A task lê o Secret Block. Erros do OpenWeatherMap são tratados sem imprimir a URL da requisição. |

## Regras de decisão

Após separar as conferências manuais, chuva acumulada abaixo do limite gera indenização igual ao valor segurado multiplicado pelo fator. Do limite até 120% dele, incluindo os extremos, há alerta se a previsão total for inferior a 5 mm. As demais apólices ficam sem acionamento. Os logs mostram as quantidades e as apólices de cada grupo.
