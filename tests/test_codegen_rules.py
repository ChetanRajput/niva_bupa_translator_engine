"""Translator rules that need no Spark: additional columns and context variables."""
import pytest

from translator.codegen import CONN_CTX, SECRET_CTX, context_keys, output_columns, used_context
from translator.sql import SqlUnsupported

ENC = '"pgp_sym_encrypt(?,\'"+context.secretkey+"\')::varchar"'
COLS = [{"name": "id"}, {"name": "Email"}, {"name": "Phone"}]


def node(*add):
    return {"tables": {"ADD_COLS": [dict(zip(("NAME", "POS", "REFCOL", "SQL"), a)) for a in add]}}


def test_replace_encrypts_reference_column():
    sel, notes = output_columns(node(('"Email"', "REPLACE", "Email", ENC)), COLS, False)
    assert sel == ('F.col("id").alias("id"), pgp_encrypt_col("Email", \'secretkey\', env).alias("Email"), '
                   'F.col("Phone").alias("Phone")')
    assert notes == []


def test_reference_column_matched_like_talend():
    # Talend compares REFCOL with the schema label exactly: no match, no change
    sel, notes = output_columns(node(('"Email"', "REPLACE", "email", ENC)), COLS, False)
    assert "pgp_encrypt_col" not in sel and "ignored" in notes[0]


def test_replace_naming_a_column_twice_is_a_stub():
    with pytest.raises(SqlUnsupported):
        output_columns(node(('"Phone"', "REPLACE", "id", ENC)), COLS, False)


def test_other_additional_columns_are_stubs():
    with pytest.raises(SqlUnsupported):
        output_columns(node(('"x"', "AFTER", "id", '"now()"')), COLS, False)


def test_context_keys():
    job = {"context_types": {k: "id_String" for k in
                             ("dbserver", "targetdbport", "javaurl", "secretkey", "dbpassword", "toemail", "env",
                              "targetdbserver")}}
    assert SECRET_CTX.search("secretkey") and CONN_CTX.search("javaurl")
    used = used_context('x = jconcat("failed for : ", context.targetdbserver) + context.get("env")')
    assert used == {"targetdbserver", "env"}
    assert context_keys(job, used) == ["toemail", "env", "targetdbserver"]
