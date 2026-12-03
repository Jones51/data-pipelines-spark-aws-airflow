# Data Pipelines and Cloud Data Lakes: Spark, AWS e Airflow

Repositório de estudos do curso **"Data Pipelines and Cloud Data Lakes: Spark, AWS, and Airflow"**.

## Estrutura

| Pasta | Conteúdo |
|---|---|
| `scripts/` | Notebooks Jupyter com os exercícios (PySpark) |
| `src/` | Pacote Python do projeto |
| `data/` | Datasets locais — **não versionados** (ver abaixo) |

## Ambiente

- Python 3.12 + [uv](https://docs.astral.sh/uv/)
- Java 17 (Eclipse Temurin), com `JAVA_HOME` configurado
- Windows: `winutils.exe` e `hadoop.dll` em `C:\hadoop\bin`, com `HADOOP_HOME=C:\hadoop`

```bash
uv sync
uv run jupyter lab
```

## Dados

Os notebooks usam os dados públicos do [Inside Airbnb](https://insideairbnb.com/get-the-data/)
(`listings.csv`, `calendar.csv`, `reviews.csv`). Baixe-os e coloque-os em `data/`.
