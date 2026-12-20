from scripts.error_analysis import classify, gate_effect, ungated


def test_classify_kinds():
    assert classify("action", None, None) is None
    assert classify("action", None, "allowed") == "spurious"
    assert classify("action", "allowed", None) == "missed"
    assert classify("action", "allowed", "Allowed") == "correct"
    assert classify("action", "allowed", "unknown") == "wrong"


PRED = {"r1": {"record_id": "r1", "policy_topic": None, "action": "allowed", "time_window": None,
               "model_raw_fields": {"policy_topic": "refund", "action": "allowed", "time_window": "6 hours"},
               "grounding": {"fields": {"policy_topic": {"grounded": False}, "action": {"grounded": True},
                                        "time_window": {"grounded": False}}}}}


def test_ungated_restores_raw_values():
    raw = ungated(PRED)["r1"]
    assert raw["policy_topic"] == "refund" and raw["time_window"] == "6 hours" and raw["action"] == "allowed"


def test_gate_effect_classes_nulled_values_against_gold():
    gold = [{"record_id": "r1", "policy_topic": "refund", "action": "allowed", "time_window": None}]
    effect = gate_effect(gold, PRED)
    assert effect["by_field"]["policy_topic"] == {"cost: right value removed": 1}
    assert effect["by_field"]["time_window"] == {"benefit: spurious value removed": 1}


LIST_PRED = {"r1": {"record_id": "r1", "clause_text": "Refund within 24 hours. No refund after departure.",
                    "eligibility_conditions": ["within 24 hours"], "exceptions": ["after departure"],
                    "penalty_amount": None, "time_window": None, "penalty_currency": None, "action": None,
                    "model_raw_fields": {"eligibility_conditions": ["within 24 hours", "gold members only"],
                                         "exceptions": ["after departure"], "penalty_amount": 50,
                                         "time_window": "24 hours", "penalty_currency": "USD", "action": "allowed",
                                         "citations": {"time_window": "No refund after departure",
                                                       "penalty_currency": "fee in USD",
                                                       "action": ["Refund within 24 hours"]}},
                    "grounding": {"fields": {
                        "eligibility_conditions": {"items": [{"item": "within 24 hours", "grounded": True},
                                                             {"item": "gold members only", "grounded": False}]},
                        "exceptions": {"items": [{"item": "after departure", "grounded": True}]},
                        "penalty_amount": {"quote": None, "grounded": False},
                        "time_window": {"quote": "No refund after departure", "grounded": False},
                        "penalty_currency": {"quote": "fee in USD", "grounded": False},
                        "action": {"quote": None, "grounded": False}}}}}
LIST_GOLD = [{"record_id": "r1", "eligibility_conditions": ["within 24 hours"], "exceptions": ["after departure"]}]


def test_gate_effect_counts_a_list_field_only_when_an_item_was_dropped():
    effect = gate_effect(LIST_GOLD, LIST_PRED)
    assert "exceptions" not in effect["by_field"]
    assert sum(effect["by_field"]["eligibility_conditions"].values()) == 1


def test_gate_reasons_split_scalar_values_and_count_list_items():
    from scripts.error_analysis import gate_reasons

    assert gate_reasons(LIST_GOLD, LIST_PRED) == {
        "scalar": {"asserted": 4, "grounded": 0, "no_quote": 1, "quote_not_a_string": 1,
                   "quote_not_in_clause": 1, "value_not_in_quote": 1},
        "list_items": {"asserted": 3, "dropped": 1}}
