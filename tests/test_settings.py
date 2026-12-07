from workshop.settings import load_settings, schema_for_user


def test_schema_for_user():
    assert schema_for_user("Jihed.BenSalah@wimbeetech.com") == "jihed_bensalah"
    assert schema_for_user("a-b+c@x.com") == "a_b_c"


def test_load_settings(root):
    s = load_settings("jdoe", root)
    assert s.catalog == "wimbee_dbx_workshop"
    assert s.cs == "wimbee_dbx_workshop.jdoe"
    assert s.raw_dir == "/Volumes/wimbee_dbx_workshop/shared/raw"
    assert s.doc_index == "wimbee_dbx_workshop.jdoe.doc_chunks_index"
    assert s.solution_doc_index == "wimbee_dbx_workshop.solution.doc_chunks_index"
    assert s.chat_model and s.embedding_model and s.ai_search_endpoint
    assert s.max_rows == 50
