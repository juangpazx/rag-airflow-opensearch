# RAG con Airflow, OpenSearch y Claude

Chatbot que responde preguntas usando los documentos de una empresa.
Ejemplo incluido: una clínica dental con 11 documentos de horarios, precios, seguros, urgencias y más.

- **Airflow** carga los documentos cada día.
- **OpenSearch** los busca con búsqueda híbrida: palabras clave más significado.
- **Claude** responde solo con lo que encuentra y cita la fuente.
- **Evaluación** con 30 preguntas que mide qué tipo de búsqueda funciona mejor.

[![Demo](img/demo.gif)](media/demo.mp4)

**[Vídeo de 48 segundos con voz](media/demo.mp4)**

## Resultados de la evaluación

30 preguntas escritas como las haría un paciente real. Muchas usan palabras distintas a las del documento: "aparatos" en vez de "brackets", o "críos" en vez de "niños".

| Búsqueda | hit@1 | recall@3 | MRR |
|---|---|---|---|
| BM25, palabras clave | 0.63 | 0.87 | 0.74 |
| Vectores, significado | 0.73 | 0.90 | 0.82 |
| **Híbrida** | **0.80** | **0.93** | **0.85** |

![Evaluación](img/eval.png)

- **hit@1**: el documento correcto sale el primero.
- **recall@3**: el documento correcto está entre los 3 que recibe Claude.
- **MRR**: premia que el documento correcto salga lo más arriba posible.

La búsqueda híbrida acierta a la primera el 80% de las veces, frente al 63% de BM25.
Los fallos que quedan están en `evals/results.json`. Por ejemplo, "¿Hacéis Invisalign?" falla porque el modelo de vectores no conoce bien esa marca.

Para repetirla: `python evals/run_eval.py`

## Capturas

**El DAG en Airflow**: prepara OpenSearch, lista los archivos e indexa cada uno en paralelo.

![Grafo del DAG](img/03-graph.png)

**Ejecuciones**: todas correctas.

![Ejecuciones](img/02-runs.png)

**Búsqueda híbrida**: cada pregunta encuentra el documento correcto.

![Búsqueda](img/04-search.png)

## Cómo funciona

```
docs/*.md -> Airflow (DAG ingest_docs) -> OpenSearch
                                            índice "docs": texto + vector de 384 dimensiones
                                            el vector lo calcula un modelo dentro de OpenSearch

pregunta -> ask.py -> búsqueda híbrida (BM25 + vectores) -> Claude responde con esos trozos
```

1. **setup**: despliega el modelo de embeddings dentro de OpenSearch y crea los pipelines y el índice.
2. **list_files**: lista los documentos de `docs/`.
3. **index_file**: una tarea por documento, en paralelo. Cada trozo se guarda con su vector.
4. **report**: cuenta los trozos indexados.

## Arrancar

Necesitas Docker y Python 3.10 o superior.

```bash
docker compose up -d
pip install -r requirements.txt
```

- Airflow: http://localhost:8080. En local entra sin login.
- Activa el DAG `ingest_docs` y lánzalo. La primera vez tarda unos 5 minutos porque descarga el modelo.
- Pregunta:

```bash
ant auth login   # o define ANTHROPIC_API_KEY
python ask.py "¿Cuánto cuesta cancelar una cita el mismo día?"
```

Tests: `python test_rag_lib.py`

## Conceptos clave

**Airflow**
- **DAG**: el flujo de trabajo. Aquí `ingest_docs`, con 4 tareas.
- **Dynamic task mapping**: `index_file.expand(...)` crea una tarea por archivo y las ejecuta en paralelo.
- **Retries**: si una tarea falla, Airflow la reintenta 2 veces con 1 minuto de espera.
- **Postgres** como base de datos de Airflow. Con SQLite, la que trae por defecto, las 11 tareas en paralelo se bloquean (`database is locked`).
- **execution_timeout**: `setup` tiene 20 minutos como máximo, porque descarga el modelo.
- **Schedule**: `@daily`. `catchup=False` evita ejecutar todos los días pasados.
- **XCom**: así pasa la lista de archivos de una tarea a otra.

**OpenSearch**
- **ML Commons**: ejecuta el modelo `paraphrase-multilingual-MiniLM-L12-v2` dentro de OpenSearch. No hace falta un servicio aparte para los embeddings.
- **Ingest pipeline**: al guardar un documento, calcula su vector automáticamente.
- **k-NN con HNSW**: índice de vectores para buscar por similitud de coseno.
- **Búsqueda neural**: convierte la pregunta en vector y busca los más parecidos.
- **Búsqueda híbrida**: un search pipeline normaliza las puntuaciones de BM25 y de vectores entre 0 y 1, y las combina con pesos 0.3 y 0.7.
- **IDs estables**: `archivo-0`, `archivo-1`... Ejecutar el DAG dos veces no duplica datos.

**RAG**
- **Chunking**: trozos de 200 palabras que se solapan 40, para no cortar ideas por la mitad.
- **Grounding**: el prompt obliga a Claude a responder solo con los documentos y citar la fuente.
- **Evaluación de retrieval**: si la búsqueda no trae el documento correcto, el LLM no puede responder bien. Por eso se mide primero.

## Siguientes pasos

- Ajustar los pesos de la búsqueda híbrida con un conjunto de preguntas separado, para no sobreajustar a la evaluación.
- Reranking de los resultados con un modelo cross-encoder.
- Evaluar también las respuestas de Claude, no solo la búsqueda.
- Leer PDFs además de texto.
