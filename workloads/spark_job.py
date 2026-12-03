import sys
from importlib import import_module
from common import session

layer = sys.argv[1]
spark, paths = session(layer)
try:
    import_module(layer + ".build").build(spark, paths)
finally:
    spark.stop()
