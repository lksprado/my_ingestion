import json
from types import SimpleNamespace

import pandas as pd
import pytest

import pipelines.livros.openlibrary.openlibrary_etl as ol

COMPLETA = {
    "url": "http://openlibrary.org/books/OL19776012M/A_divina_comedia",
    "key": "/books/OL19776012M",
    "title": "A divina comédia",
    "subtitle": "Inferno",
    "authors": [{"url": "http://openlibrary.org/authors/OL29303A", "name": "Dante"}],
    "by_statement": "Por Dante Alighieri.",
    "number_of_pages": 900,
    "pagination": "v. ;",
    "identifiers": {
        "isbn_10": ["857326120X"],
        "oclc": ["1", "2"],
        "openlibrary": ["OL19776012M"],
    },
    "classifications": {"dewey_decimal_class": ["851"]},
    "publishers": [{"name": "Editora 34"}],
    "publish_places": [{"name": "São Paulo"}],
    "publish_date": "Jun 06, 2009",
    "subjects": [{"name": "Poesia", "url": "u1"}, {"name": "Itália", "url": "u2"}],
    "notes": {"type": "/type/text", "value": "Edição bilíngue."},
    "cover": {"small": "s.jpg", "medium": "m.jpg", "large": "l.jpg"},
}


def test_parse_landing_completa():
    row = ol.parse_landing({"isbn": "9788573261202", "resposta": COMPLETA}).iloc[0]
    assert row["isbn_consultado"] == "9788573261202"
    assert row["key"] == "/books/OL19776012M"
    assert row["authors"] == "Dante"
    assert row["publishers"] == "Editora 34"
    assert row["publish_places"] == "São Paulo"
    assert row["subjects"] == "Poesia, Itália"
    assert row["isbn_10"] == "857326120X"
    assert row["isbn_13"] is None
    assert row["oclc"] == "1, 2"
    assert row["openlibrary_id"] == "OL19776012M"
    assert row["dewey_decimal_class"] == "851"
    assert row["lc_classifications"] is None
    assert row["notes"] == "Edição bilíngue."
    assert row["cover_url"] == "l.jpg"
    assert row["number_of_pages"] == 900


def test_parse_landing_minima():
    resposta = {"key": "/books/OL1M", "title": "O estrangeiro", "notes": "texto"}
    row = ol.parse_landing({"isbn": "8501014869", "resposta": resposta}).iloc[0]
    assert row["title"] == "O estrangeiro"
    assert row["notes"] == "texto"
    for col in ["authors", "subjects", "isbn_10", "cover_url", "number_of_pages"]:
        assert row[col] is None


def test_chave():
    assert ol.chave("857326120X") == "857326120x"


def test_read_livros_filtra_e_deduplica_por_isbn(monkeypatch):
    df = pd.DataFrame(
        {
            "titulo": ["A divina comédia 1", "A divina comédia 2", "Sem", "Lixo"],
            "autor": ["Dante", "Dante", "Fulano", None],
            "isbn": ["978-85-7326-120-2", "9788573261202", "0", "123"],
        }
    )

    class FakeDb:
        def __init__(self, *a, **k):
            pass

        def read_sql(self, sql):
            return df

    monkeypatch.setattr(ol, "PostgresClient", FakeDb)
    cfg = SimpleNamespace(
        options={
            "seed_column": "livros",
            "author_column": "autor",
            "isbn_column": "isbn",
            "seed_table": "seeds.seed_biblioteca",
        }
    )
    assert ol.read_livros(cfg) == [("A divina comédia 1", "Dante", "9788573261202")]


class FakeHttp:
    def __init__(self, respostas):
        self.respostas = respostas
        self.bibkeys = []

    def get_json(self, url, params, headers):
        self.bibkeys.append(params["bibkeys"])
        return self.respostas[params["bibkeys"].removeprefix("ISBN:")]

    def save_json(self, data, output_dir, filename):
        path = output_dir / filename
        path.write_text(json.dumps(data))
        return path


LIVROS = [
    ("A divina comédia", "Dante", "9788573261202"),
    ("Some", None, "9786599999990"),
    ("Caiu", None, "8501014869"),
]


def _extract(monkeypatch, tmp_path, respostas):
    cfg = SimpleNamespace(
        options={"chaves_file": "chaves.csv"},
        parameter_dir=tmp_path,
        landing_dir=tmp_path,
        landing_file="{slug}.json",
        url_base="u",
    )
    http = FakeHttp(respostas)
    monkeypatch.setattr(ol, "read_livros", lambda cfg: LIVROS)
    monkeypatch.setattr(ol, "HttpClient", lambda *a, **k: http)
    ol.extract(cfg)
    return http


def test_extract_grava_so_o_encontrado(monkeypatch, tmp_path):
    respostas = {
        "9788573261202": {"ISBN:9788573261202": COMPLETA},
        "9786599999990": {},
        "8501014869": None,
    }
    _extract(monkeypatch, tmp_path, respostas)
    assert [p.name for p in tmp_path.glob("*.json")] == ["9788573261202.json"]
    salvo = json.loads((tmp_path / "9788573261202.json").read_text())
    assert salvo["isbn"] == "9788573261202" and salvo["resposta"] == COMPLETA
    chaves = pd.read_csv(tmp_path / "chaves.csv", dtype=str)["chave"].tolist()
    assert chaves == ["9788573261202", "9786599999990", "8501014869"]


def test_extract_nao_encontrado_nao_e_falha(monkeypatch, tmp_path):
    _extract(monkeypatch, tmp_path, {isbn: {} for *_, isbn in LIVROS})


def test_extract_tudo_com_erro_falha(monkeypatch, tmp_path):
    with pytest.raises(RuntimeError, match="sem nenhum sucesso"):
        _extract(monkeypatch, tmp_path, {isbn: None for *_, isbn in LIVROS})


def test_extract_nao_consulta_o_que_ja_esta_no_landing(monkeypatch, tmp_path):
    (tmp_path / "9788573261202.json").write_text("{}")
    http = _extract(monkeypatch, tmp_path, {"9786599999990": {}, "8501014869": {}})
    assert http.bibkeys == ["ISBN:9786599999990", "ISBN:8501014869"]
