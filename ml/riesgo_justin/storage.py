"""Small JSON/path adapter for local files and Spark's Hadoop filesystem."""
import json
from pathlib import Path


def join(root, *parts):
    return root.rstrip("/") + "/" + "/".join(str(p).strip("/") for p in parts)


def exists(spark, uri):
    if "://" not in uri:
        return Path(uri).exists()
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def read_json(spark, uri):
    if "://" not in uri:
        return json.loads(Path(uri).read_text(encoding="utf-8"))
    text = "\n".join(r.value for r in spark.read.text(uri).collect())
    return json.loads(text)


def write_json(spark, uri, payload):
    text = json.dumps(payload, indent=2, ensure_ascii=False, default=str)
    if "://" not in uri:
        path = Path(uri)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return
    from procesamiento.batch.integrar_historico import escribir_texto
    escribir_texto(spark, uri, text)
