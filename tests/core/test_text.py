import pandas as pd
import pytest

from core.text import (
    normalizar_isbn,
    normalize_string,
    sanitize_columns,
    sanitize_values,
    strip_newlines,
)


def test_normalize_string():
    assert normalize_string("Ações Ordinárias") == "acoes_ordinarias"
    assert normalize_string("  Renda - Fixa__ ") == "renda_fixa"


def test_sanitize_columns_matches_legacy_behavior():
    df = pd.DataFrame(columns=["Nome Ação", "ultimoStatus.uri", "Valor (R$)", 42])
    out = sanitize_columns(df)
    assert list(out.columns) == ["nome_acao", "ultimostatus_uri", "valor__r__", "42"]
    assert list(df.columns)[0] == "Nome Ação"  # original intacto


def test_sanitize_values_skips_numeric_and_excluded():
    df = pd.DataFrame({"nome": ["José, da Silva"], "url": ["http://x/A"], "n": [1]})
    out = sanitize_values(df, exclude=["url"])
    assert out["nome"].tolist() == ["JOSE DA SILVA"]
    assert out["url"].tolist() == ["http://x/A"]
    assert out["n"].tolist() == [1]


def test_sanitize_values_keeps_nulls():
    df = pd.DataFrame({"nome": ["Ana", None, float("nan")]})
    out = sanitize_values(df)
    assert out["nome"].tolist()[0] == "ANA"
    assert out["nome"].isna().tolist() == [False, True, True]


def test_strip_newlines_only_text_columns():
    df = pd.DataFrame({"t": ["a\r\nb\nc"], "n": [1]})
    assert strip_newlines(df)["t"].tolist() == ["a b c"]


def test_strip_newlines_str_and_mixed_object_columns():
    df = pd.DataFrame(
        {
            "t": pd.Series(["a\nb", None, "c", "d\r\n\ne"], dtype="str"),
            "misto": pd.Series(["x\ny", {"k": "v\n"}, None, 1], dtype=object),
        }
    )
    out = strip_newlines(df)
    assert out["t"].tolist()[0] == "a b"
    assert pd.isna(out["t"].iloc[1])
    assert out["t"].tolist()[2:] == ["c", "d e"]
    assert out["misto"].tolist() == ["x y", {"k": "v\n"}, None, 1]
    assert df["t"].iloc[0] == "a\nb"  # não altera o original


@pytest.mark.parametrize(
    ("valor", "esperado"),
    [
        ("9788525049612", "9788525049612"),
        (" 978-85-250-4961-2 ", "9788525049612"),
        ("8501014869", "8501014869"),
        ("85-7326-120-x", "857326120X"),
        ("0", None),
        ("", None),
        (None, None),
        ("123", None),
        ("97885250496", None),
        ("X501014869", None),
    ],
)
def test_normalizar_isbn(valor, esperado):
    assert normalizar_isbn(valor) == esperado
