# RAG con Airflow, OpenSearch y Claude

Chatbot que responde preguntas usando los documentos de una empresa.
Ejemplo incluido: una clínica dental con horarios, precios y política de cancelaciones.

![Demo](img/demo.gif)

## Capturas

**El DAG en Airflow**: tres tareas, y `index_file` se ejecuta una vez por documento, en paralelo.

![Grafo del DAG](img/03-graph.png)

**Ejecuciones**: dos ejecuciones correctas y ningún fallo.

![Ejecuciones](img/02-runs.png)

**Búsqueda en OpenSearch**: cada pregunta encuentra el documento correcto.

![Búsqueda](img/04-search.png)

## Cómo funciona

```
docs/*.md  ->  Airflow (DAG ingest_docs)  ->  OpenSearch (índice "docs")
                                                    |
pregunta  ->  ask.py  ->  búsqueda en OpenSearch  ->  Claude responde con esos trozos
```

1. **Airflow** lee cada documento de `docs/`, lo corta en trozos y los guarda en OpenSearch. Se ejecuta cada día.
2. **OpenSearch** guarda los trozos y los busca por palabras clave con BM25.
3. **ask.py** busca los 4 trozos más relevantes y se los pasa a Claude.
4. **Claude** responde solo con esa información y cita el documento.

## Arrancar

Necesitas Docker y Python 3.10 o superior.

```bash
docker compose up -d
pip install -r requirements.txt
```

- Airflow: http://localhost:8080. En local entra sin login.
- Activa el DAG `ingest_docs` y lánzalo.
- Pregunta:

```bash
ant auth login   # o define ANTHROPIC_API_KEY
python ask.py "¿Cuánto cuesta cancelar una cita el mismo día?"
```

Test: `python test_rag_lib.py`

## Conceptos clave

**Airflow**
- **DAG**: el flujo de trabajo. Aquí `ingest_docs`, con 3 tareas.
- **Task**: cada paso. `list_files`, `index_file` y `report`.
- **Dynamic task mapping**: `index_file.expand(...)` crea una tarea por archivo y las ejecuta en paralelo.
- **Retries**: si una tarea falla, Airflow la reintenta 2 veces con 1 minuto de espera.
- **Schedule**: `@daily`. `catchup=False` evita ejecutar todos los días pasados.
- **XCom**: así pasa la lista de archivos de una tarea a otra.

**OpenSearch**
- **Índice**: como una tabla. Aquí se llama `docs`.
- **Mapping**: los campos y su tipo. `text` se analiza para buscar, `source` es exacto.
- **BM25**: el algoritmo de búsqueda por palabras por defecto.
- **Bulk**: inserta muchos documentos en una sola llamada.
- **IDs estables**: `archivo-0`, `archivo-1`... Ejecutar el DAG dos veces no duplica datos.

**RAG**
- **Chunking**: trozos de 200 palabras que se solapan 40, para no cortar ideas por la mitad.
- **Grounding**: el prompt obliga a Claude a responder solo con los documentos y citar la fuente.

## Siguientes pasos

- Búsqueda semántica con embeddings y el plugin k-NN de OpenSearch.
- Búsqueda híbrida: BM25 más vectores.
- Leer PDFs además de texto.
