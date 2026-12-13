import pytest

from pib import config, datagen


@pytest.fixture(scope="session")
def tiny_data(tmp_path_factory):
    """TPC-H at SF 0.001 plus a small change stream, in a temp directory."""
    d = tmp_path_factory.mktemp("pibdata")
    old = config.DATA_DIR
    config.DATA_DIR = d
    try:
        datagen.generate_tpch(0.001)
        sp = datagen.StreamParams(sf=0.001, n_events=400, seed=7)
        stream = datagen.generate_stream(sp)
        yield {"sf": 0.001, "params": sp, "stream": stream, "dir": d}
    finally:
        config.DATA_DIR = old
