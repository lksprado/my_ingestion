import json
from types import SimpleNamespace

import pandas as pd
import pytest

import pipelines.livros.brasilapi.brasilapi_etl as ba

COMPLETA = {
    "isbn": "9788535914849",
    "title": "1984",
    "subtitle": None,
    "authors": ["George Orwell", "Alexandre Hubner"],
    "publisher": "Companhia das Letras",
    "synopsis": "Distopia.",
    "dimensions": {"width": 13, "height": 21, "unit": "CENTIMETER"},
    "year": 2009,
    "format": "PHYSICAL",
    "page_count": 416,
    "subjects": ["Ficção inglesa"],
    "location": "São Paulo, SP",
    "retail_price": {"currency": "BRL", "amount": 54.9},
    "cover_url": None,
    "provider": "cbl",
}

MINIMA = {
    "isbn": "857326120X",
    "title": "A DIVINA COMEDIA",
    "subtitle": None,
    "authors": [],
    "publisher": "Editora 34",
    "synopsis": None,
    "dimensions": None,
    "year": None,
    "format": "DIGITAL",
    "page_count": None,
    "subjects": [],
    "location": None,
    "retail_price": None,
    "cover_url": None,
    "provider": "cbl",
}


def test_parse_landing_completa():
    row = ba.parse_landing({"isbn": "9788535914849", "resposta": COMPLETA}).iloc[0]
    assert row["isbn_consultado"] == "9788535914849"
    assert row["title"] == "1984"
    assert row["authors"] == "George Orwell, Alexandre Hubner"
    assert row["subjects"] == "Ficção inglesa"
    assert (row["width"], row["height"], row["dimension_unit"]) == (
        13,
        21,
        "CENTIMETER",
    )
    assert json.loads(row["retail_price"]) == {"currency": "BRL", "amount": 54.9}


def test_parse_landing_minima_e_isbn_em_outro_formato():
    row = ba.parse_landing({"isbn": "9788573261202", "resposta": MINIMA}).iloc[0]
    assert row["isbn_consultado"] == "9788573261202"
    assert row["isbn"] == "857326120X"
    assert row["authors"] is None
    assert row["subjects"] is None
    assert row["width"] is None and row["dimension_unit"] is None
    assert row["retail_price"] is None


def test_chave():
    assert ba.chave("857326120X") == "857326120x"


def test_read_livros_filtra_e_deduplica_por_isbn(monkeypatch):
    df = pd.DataFrame(
        {
            "titulo": ["A divina comédia 1", "A divina comédia 2", "Sem", "Lixo", "X"],
            "autor": ["Dante", "Dante", "Fulano", None, None],
            "isbn": ["978-85-7326-120-2", "9788573261202", "0", "123", "85-7326-120-x"],
        }
    )

    class FakeDb:
        def __init__(self, *a, **k):
            pass

        def read_sql(self, sql):
            return df

    monkeypatch.setattr(ba, "PostgresClient", FakeDb)
    cfg = SimpleNamespace(
        options={"seed_column": "livros", "author_column": "autor"}
        | {"isbn_column": "isbn", "seed_table": "seeds.seed_biblioteca"}
    )
    assert ba.read_livros(cfg) == [
        ("A divina comédia 1", "Dante", "9788573261202"),
        ("X", None, "857326120X"),
    ]


class FakeHttp:
    def __init__(self, respostas):
        self.respostas = respostas
        self.urls = []

    def get_json_status(self, url):
        self.urls.append(url)
        return self.respostas[url.rsplit("/", 1)[-1]]

    def save_json(self, data, output_dir, filename):
        path = output_dir / filename
        path.write_text(json.dumps(data))
        return path


def _extract(monkeypatch, tmp_path, respostas, livros):
    cfg = SimpleNamespace(
        options={"chaves_file": "chaves.csv"},
        parameter_dir=tmp_path,
        landing_dir=tmp_path,
        landing_file="{slug}.json",
        url_base="u",
    )
    http = FakeHttp(respostas)
    monkeypatch.setattr(ba, "read_livros", lambda cfg: livros)
    monkeypatch.setattr(ba, "HttpClient", lambda *a, **k: http)
    ba.extract(cfg)
    return http


LIVROS = [
    ("1984", "Orwell", "9788535914849"),
    ("Some", None, "9781234567897"),
    ("Caiu", None, "8501014869"),
]


def test_extract_grava_so_o_encontrado(monkeypatch, tmp_path):
    respostas = {
        "9788535914849": (COMPLETA, 200),
        "9781234567897": (None, 400),
        "8501014869": (None, None),
    }
    _extract(monkeypatch, tmp_path, respostas, LIVROS)
    assert sorted(p.name for p in tmp_path.glob("*.json")) == ["9788535914849.json"]
    salvo = json.loads((tmp_path / "9788535914849.json").read_text())
    assert salvo["isbn"] == "9788535914849" and salvo["resposta"] == COMPLETA
    chaves = pd.read_csv(tmp_path / "chaves.csv", dtype=str)["chave"].tolist()
    assert chaves == ["9788535914849", "9781234567897", "8501014869"]


def test_extract_nao_encontrado_nao_e_falha(monkeypatch, tmp_path):
    respostas = {isbn: (None, 400) for *_, isbn in LIVROS}
    _extract(monkeypatch, tmp_path, respostas, LIVROS)  # não levanta


def test_extract_tudo_com_erro_falha(monkeypatch, tmp_path):
    respostas = {isbn: (None, 503) for *_, isbn in LIVROS}
    with pytest.raises(RuntimeError, match="sem nenhum sucesso"):
        _extract(monkeypatch, tmp_path, respostas, LIVROS)


def test_extract_nao_consulta_o_que_ja_esta_no_landing(monkeypatch, tmp_path):
    (tmp_path / "9788535914849.json").write_text("{}")
    respostas = {
        "9781234567897": (None, 400),
        "8501014869": (MINIMA, 200),
    }
    http = _extract(monkeypatch, tmp_path, respostas, LIVROS)
    assert http.urls == ["u/9781234567897", "u/8501014869"]
