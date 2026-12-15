# Pipeline de Vendas | Databricks

Pipeline de Engenharia de Dados desenvolvido no Databricks para simular o processamento de dados de vendas de produtos de Natal, desde a ingestão de arquivos JSON até a disponibilização de informações analíticas.

O projeto integra quatro entidades: [clientes](src/sdp_vendas/customers/customers-pipeline.sql), [produtos](src/sdp_vendas/products/products-pipeline.sql), [pedidos](src/sdp_vendas/orders/orders-pipeline.sql) e [status dos pedidos](src/sdp_vendas/status/status-pipeline.sql). Os [dados de exemplo](data/landing), fictícios, são armazenados em um Volume do Unity Catalog e ingeridos pelo **Auto Loader**, que identifica novos arquivos e permite realizar cargas incrementais sem processar novamente os arquivos já ingeridos.

## Arquitetura

O processamento segue a arquitetura Medallion, dividida em três camadas:

- **Bronze:** recebe os arquivos JSON por meio de Streaming Tables, preservando os dados das fontes e registrando o arquivo de origem e o horário de processamento.
- **Silver:** realiza a limpeza, a transformação e a validação dos registros. Para garantir a qualidade dos dados, são utilizadas Data Quality Expectations. Nas dimensões de clientes e produtos, o AUTO CDC aplica a estratégia SCD Type 1, inserindo, atualizando ou removendo registros, sem preservar versões históricas.
- **Gold:** disponibiliza informações consolidadas por meio de Materialized Views, permitindo análises sobre vendas, produtos, clientes e pedidos.

O desenvolvimento dos fluxos é realizado com **Lakeflow Spark Declarative Pipelines**, que gerencia as dependências entre tabelas, transformações e validações, sem a necessidade de implementar manualmente a lógica de execução.

## Processamento incremental

Para demonstrar o comportamento incremental do pipeline, foram realizadas duas execuções com diferentes conjuntos de arquivos.

### Run 1 — Carga inicial

Na primeira execução, foram disponibilizados apenas os arquivos `00.json`. O Auto Loader ingeriu os dados nas tabelas Bronze, e o AUTO CDC fez a carga inicial das dimensões de clientes e produtos.

| Entidade | Ingeridos | Na Silver | Descartados pelas Expectations |
|---|---|---|---|
| Pedidos | 200 | 184 | 16 |
| Status | 698 | 655 | 43 |
| Clientes | 15 | 13 | 2 |
| Produtos | 10 | 10 | 0 |

Por ser a primeira execução, todas as Materialized Views da Gold foram calculadas por completo (*full recompute*).

![Run 1 — Carga inicial](images/run-1.png)

### Run 2 — Carga incremental

Após a primeira execução, foram adicionados os arquivos `01.json` de clientes, produtos e pedidos. O Auto Loader processou somente esses novos dados, sem ingerir novamente os arquivos `00.json`.

- **Pedidos:** 20 novos registros chegaram à Silver.
- **Clientes:** dos 5 eventos, o AUTO CDC atualizou 3 clientes e removeu 1. Um deles tinha duas atualizações, e o SCD Type 1 mantém apenas a mais recente.
- **Produtos:** dos 2 eventos, 1 registro foi aplicado na dimensão.
- **Status:** não houve arquivo novo.

Na Gold, o Lakeflow escolheu como atualizar cada Materialized View:

| Atualização | Materialized Views |
|---|---|
| Incremental | `full_order_info_gold`, `sales_by_city_gold`, `orders_by_date_gold` |
| Recomputação completa | `sales_by_product_gold` |
| Sem alterações | `delivered_orders_gold`, `canceled_orders_gold` |

![Run 2 — Carga incremental](images/run-2.png)

## Camada Gold

Foram desenvolvidas seis Materialized Views para disponibilizar diferentes perspectivas analíticas:

| Materialized View | Objetivo |
|---|---|
| `full_order_info_gold` | Consolidar os pedidos com seu histórico de status. |
| `sales_by_product_gold` | Analisar vendas por produto, sem os pedidos cancelados. |
| `sales_by_city_gold` | Analisar vendas pela cidade do cliente. |
| `orders_by_date_gold` | Acompanhar a quantidade de pedidos e a receita por data. |
| `delivered_orders_gold` | Disponibilizar os pedidos entregues e os dias até a entrega. |
| `canceled_orders_gold` | Disponibilizar os pedidos cancelados e os dias até o cancelamento. |

## Qualidade de dados

As **Data Quality Expectations** validam os registros durante o processamento, com três comportamentos em caso de violação:

| Ação | O que acontece | Exemplos no projeto |
|---|---|---|
| Aviso (*warn*) | O registro é mantido e a violação é contabilizada. | Total do pedido maior que zero; nome e endereço do cliente preenchidos. |
| Descarte (*drop row*) | O registro não segue para a tabela de destino. | Quantidade e preço maiores que zero; e-mail e status válidos. |
| Falha (*fail update*) | A atualização do pipeline é interrompida. | `customer_id` do pedido e `operation` do cliente preenchidos. |

## Linhagem de dados

Na ingestão, cada registro recebe na Bronze o nome do arquivo JSON de origem, obtido de `_metadata.file_name` e gravado na coluna `source_file`, além do horário de processamento em `processing_time`. Com isso, é possível identificar de qual carga veio cada registro. Essas colunas também são mantidas nas dimensões de clientes e produtos da Silver. O grafo do pipeline complementa essa visão, mostrando as dependências entre as tabelas.

## Observabilidade

O acompanhamento é feito pela própria interface do Databricks:

- **Jobs:** histórico de execuções, status de cada tarefa, tempo de execução (por run e por tarefa) e falhas. O histórico permite comparar as runs e acompanhar o tempo médio de execução.
- **Pipelines:** grafo com o status e a duração de cada tabela, volumetria (registros gravados, atualizados e removidos), resultados das Expectations e tipo de atualização das Materialized Views. O log de eventos detalha erros e avisos.

## Orquestração e implantação

A execução é gerenciada pelo [**Lakeflow Jobs**](resources/vendas_job.job.yml). O job é disparado pela chegada de arquivos no Volume, executa o [notebook de setup](src/vendas_job/setup.ipynb) e, em seguida, o [pipeline](resources/sdp_vendas.pipeline.yml).

Para facilitar o gerenciamento e a implantação dos recursos, o projeto utiliza **Declarative Automation Bundles** (antigo Databricks Asset Bundles). As configurações são centralizadas no [`databricks.yml`](databricks.yml), com os ambientes de desenvolvimento (`dev`) e produção (`prod`), enquanto os recursos são organizados na pasta [`resources/`](resources).

## Autor

**Leonardo Prado**

Engenharia de Software — Inatel

[GitHub](https://github.com/LeoLPrado) | [LinkedIn](https://linkedin.com/in/leonardo-lprado/)
