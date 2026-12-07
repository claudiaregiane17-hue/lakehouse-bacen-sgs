# Lakehouse Bacen SGS — Pipeline Medallion (Landing → Gold)

Projeto final de Engenharia de Dados construindo um Data Lakehouse ponta a ponta no **Databricks Free Edition** com **Unity Catalog**, **Delta Lake**, **Data Quality** ativo, **idempotência (`MERGE`)** e orquestração via **Databricks Asset Bundles (`databricks.yml`)**.

---

## 1. Fonte de Dados e Pergunta de Negócio

* **API Utilizada:** Sistema Gerenciador de Séries Temporais (SGS) do Banco Central do Brasil (`https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo_serie}/dados?formato=json`).
* **Autenticação:** API pública sem necessidade de chave de acesso.
* **Parâmetro de Fatia (`codigo_serie`):**
  * `432`: Meta Selic (% a.a.)
  * `433`: IPCA — Variação Mensal (%)
  * `1`: Taxa de Câmbio — Dólar PTAX Venda (R$)
* **Pergunta de Negócio:** *"Como o juro real ex-post (taxa Selic média anualizada descontada da inflação medida pelo IPCA) e a taxa de câmbio (Dólar PTAX) evoluíram mensalmente e anualmente entre 2021 e 2026?"*

---

## 2. Arquitetura das Camadas (Unity Catalog: `lakehouse_bacen`)

1. **Landing (`/Volumes/lakehouse_bacen/bronze/landing/serie_{codigo_serie}/{YYYY-MM-DD}/dados.json`):**
   * Ingestão bruta em JSON via Python (`requests`), particionada por série e data de extração.
   * **Conferência Landing vs. API:** Validação automática (`assert total_api == total_arquivo`) garantindo 100% de integridade na gravação (3.725 registos totais entre as 3 séries).
2. **Bronze (`lakehouse_bacen.bronze.sgs_series_raw`):**
   * Notebook único parametrizado (`02_bronze`) que deriva o caminho de leitura e a partição de destino (`replaceWhere`) exclusivamente do widget `codigo_serie`.
   * Adiciona metadados de linhagem: `_ingested_at` e `_source_file`.
3. **Silver (`lakehouse_bacen.silver.sgs_series_limpa`):**
   * **Contrato explícito:** Schema tipado (`INT`, `STRING`, `DATE`, `DOUBLE`, `TIMESTAMP`) com `COMMENT` em todas as colunas.
   * **Grão:** 1 linha por `(codigo_serie, data_referencia)`.
   * **Chave do `MERGE` e Critério de Versão:** Chave composta `(codigo_serie, data_referencia)`. Como o payload do SGS não possui campo `updated_at`, utiliza-se a comparação direta de valor (`target.valor <> source.valor`) aliada à deduplicação por `_ingested_at DESC` na staging. Assim, revisões históricas do Bacen são atualizadas e reexecuções sem alteração modificam **0 linhas** (idempotência validada).
   * **Data Quality (3 Regras Ativas):**
     1. *Integridade da chave:* `codigo_serie IS NOT NULL AND data_referencia IS NOT NULL` (0 violações).
     2. *Consistência temporal:* `data_referencia <= current_date()` (0 violações).
     3. *Domínio plausível:* `valor IS NOT NULL` e, para Selic (`432`) e Dólar (`1`), `valor > 0 AND valor < 100` (0 violações).
     * *Decisão de tratamento:* Registos inválidos são filtrados antes do `MERGE` e contabilizados no log de execução.
4. **Gold (`lakehouse_bacen.gold`):**
   * `gold.juro_real_mensal`: Cruzamento mensal entre Selic média, IPCA anualizado, juro real ex-post e Dólar médio.
   * `gold.resumo_anual_indicadores`: Estatísticas anuais (contagem, soma, média, mínimo e máximo) por indicador.
   * **Conferência Gold vs. Silver:** Query de reconciliação validando igualdade exata de contagem (3.725 linhas) e soma de valores por série.

---

## 3. Orquestração (`databricks.yml`)

O pipeline completo é orquestrado pelo Job `pipeline_lakehouse_bacen_sgs`, executando as ingestões e cargas Bronze em paralelo por série (`432`, `433`, `1`), convergindo na consolidação da Silver e finalizando na atualização das tabelas Gold.# lakehouse-bacen-sgs
