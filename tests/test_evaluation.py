from workshop.evaluation import contains_key_numbers_check, load_eval_set, to_mlflow_data


def test_eval_set(root):
    data = load_eval_set(root)
    assert len(data) == 14
    assert {d["type"] for d in data} == {"analytical", "knowledge", "combined", "out_of_scope"}
    rows = to_mlflow_data(data)
    assert rows[0]["inputs"]["question"] and rows[0]["expectations"]["expected_facts"]


def test_key_numbers():
    assert contains_key_numbers_check("Revenue fell 21.6%", {"key_numbers": ["21.6"]})
    assert not contains_key_numbers_check("Revenue fell", {"key_numbers": ["21.6"]})
    assert contains_key_numbers_check("anything", {})
