"""
Offline tests for the FEC ingest's pure transforms.

The heart of this file is TestClassifyTransaction: FEC transaction types mix money
given TO a candidate with money spent to DEFEAT them, and getting that wrong would
invert the meaning of every funding figure the project publishes.
"""
from __future__ import annotations

import json

import pandas as pd
import pytest

import ingest_fec as C


# =============================
# TRANSACTION DIRECTION
# =============================
class TestClassifyTransaction:
    @pytest.mark.parametrize("code", ["24K", "24Z", "24P", "24U", "24T"])
    def test_contributions_are_funding(self, code):
        assert C.classify_transaction(code) == "contribution"

    @pytest.mark.parametrize("code", ["24E", "24F"])
    def test_independent_spending_for_is_not_a_contribution(self, code):
        """24E/24F support the candidate but are not campaign-controlled money."""
        assert C.classify_transaction(code) == "independent_for"

    @pytest.mark.parametrize("code", ["24A", "24N"])
    def test_spending_against_is_never_funding(self, code):
        """24A is an independent expenditure OPPOSING the candidate. Counting it as
        funding would report money spent to defeat a member as money backing them."""
        assert C.classify_transaction(code) == "independent_against"

    def test_coordinated_party_is_its_own_bucket(self):
        assert C.classify_transaction("24C") == "coordinated_party"

    @pytest.mark.parametrize("code", ["24G", "24H", "24I", "24R"])
    def test_transfers_and_disbursements_are_other(self, code):
        assert C.classify_transaction(code) == "other"

    @pytest.mark.parametrize("code", [None, "", "  ", "ZZ", "99X", float("nan")])
    def test_unknown_codes_fall_to_other_never_to_funding(self, code):
        """An unrecognised code must not be guessed into the funding bucket."""
        assert C.classify_transaction(code) == "other"

    def test_lowercase_is_handled(self):
        assert C.classify_transaction("24k") == "contribution"

    def test_only_one_direction_counts_as_funding(self):
        assert C.FUNDING_DIRECTION == "contribution"

    def test_against_codes_are_not_in_the_funding_direction(self):
        for code in ("24A", "24N"):
            assert C.TRANSACTION_DIRECTION[code] != C.FUNDING_DIRECTION


# =============================
# PARSING
# =============================
class TestParseFecDate:
    @pytest.mark.parametrize(
        "raw, expected",
        [("01312023", "2023-01-31"), ("12012024", "2024-12-01"), ("07042022", "2022-07-04")],
    )
    def test_parses_mmddyyyy(self, raw, expected):
        assert C.parse_fec_date(raw) == expected

    @pytest.mark.parametrize("raw", [None, "", "2023-01-31", "0131202", "abcdefgh", "13012023", "01002023"])
    def test_rejects_junk_rather_than_inventing_a_date(self, raw):
        assert C.parse_fec_date(raw) is None


class TestParseAmount:
    def test_parses_positive(self):
        assert C.parse_amount("2500") == 2500.0

    def test_keeps_negatives(self):
        """Negative rows are refunds/redesignations; abs() would inflate totals."""
        assert C.parse_amount("-5000") == -5000.0

    def test_parses_decimal(self):
        assert C.parse_amount("1234.56") == pytest.approx(1234.56)

    @pytest.mark.parametrize("raw", [None, "", "   ", "abc"])
    def test_unparseable_is_none(self, raw):
        assert C.parse_amount(raw) is None


class TestCycles:
    @pytest.mark.parametrize("year, cycle", [(2023, 2024), (2024, 2024), (2005, 2006), (2006, 2006)])
    def test_odd_years_roll_into_the_even_cycle(self, year, cycle):
        assert C.cycle_for_year(year) == cycle

    def test_cycles_for_congresses_matches_the_vote_side(self):
        """Congress 119 (2025-26) was elected in the 2024 cycle."""
        assert C.cycles_for_congresses([119]) == [2024]
        assert C.cycles_for_congresses(range(110, 120)) == list(range(2006, 2025, 2))


# =============================
# CANDIDATE ID INDEX
# =============================
def _person_df(rows):
    return pd.DataFrame(rows, columns=["fed_person_id", "fec_candidate_ids"])


class TestCandidateIdIndex:
    def test_maps_every_id_to_the_same_person(self):
        """A member accrues several FEC ids (House then Senate); all must resolve to
        one person or their money splits across phantom people."""
        df = _person_df([("pid-1", json.dumps(["H0MI02094", "S4MI00355"]))])
        idx = C.candidate_id_index(df)
        assert idx == {"H0MI02094": "pid-1", "S4MI00355": "pid-1"}

    def test_empty_list_contributes_nothing(self):
        assert C.candidate_id_index(_person_df([("pid-1", "[]")])) == {}

    def test_malformed_json_is_skipped_not_fatal(self):
        idx = C.candidate_id_index(_person_df([("pid-1", "not json"), ("pid-2", json.dumps(["H1"]))]))
        assert idx == {"H1": "pid-2"}

    def test_ids_are_uppercased(self):
        assert C.candidate_id_index(_person_df([("pid-1", json.dumps(["h0mi02094"]))])) == {
            "H0MI02094": "pid-1"
        }


# =============================
# CONTRIBUTION TABLE
# =============================
def _pas2(sub_id, cand_id="H0MI02094", cmte_id="C00000059", tt="24K", amt="2500",
          name="ACME PAC", dt="01312023", entity="PAC"):
    return {
        "CMTE_ID": cmte_id, "AMNDT_IND": "N", "RPT_TP": "Q1", "TRANSACTION_PGI": "P",
        "IMAGE_NUM": "1", "TRANSACTION_TP": tt, "ENTITY_TP": entity, "NAME": name,
        "CITY": "LANSING", "STATE": "MI", "ZIP_CODE": "48933", "EMPLOYER": "",
        "OCCUPATION": "", "TRANSACTION_DT": dt, "TRANSACTION_AMT": amt, "OTHER_ID": "",
        "CAND_ID": cand_id, "TRAN_ID": "A1", "FILE_NUM": "1", "MEMO_CD": "",
        "MEMO_TEXT": "", "SUB_ID": sub_id,
    }


IDX = {"H0MI02094": "pid-1"}


class TestBuildContributionTable:
    def test_schema_is_pinned(self):
        df = C.build_contribution_table([_pas2("1")], 2024, IDX)
        assert list(df.columns) == C.FEC_CONTRIBUTION_COLS

    def test_untracked_candidates_are_dropped(self):
        df = C.build_contribution_table([_pas2("1", cand_id="H0OH99999")], 2024, IDX)
        assert df.empty

    def test_resolves_the_person(self):
        df = C.build_contribution_table([_pas2("1")], 2024, IDX)
        assert df.iloc[0]["fed_person_id"] == "pid-1"

    def test_contribution_amt_is_set_for_real_contributions(self):
        df = C.build_contribution_table([_pas2("1", tt="24K", amt="2500")], 2024, IDX)
        row = df.iloc[0]
        assert row["transaction_amt"] == 2500.0
        assert row["contribution_amt"] == 2500.0

    def test_contribution_amt_is_null_for_spending_against(self):
        """The whole point of the column: summing it can't pick up opposition money."""
        df = C.build_contribution_table([_pas2("1", tt="24A", amt="99000")], 2024, IDX)
        row = df.iloc[0]
        assert row["direction"] == "independent_against"
        assert row["transaction_amt"] == 99000.0
        assert row["contribution_amt"] is None or pd.isna(row["contribution_amt"])

    def test_contribution_amt_is_null_for_independent_support(self):
        df = C.build_contribution_table([_pas2("1", tt="24E", amt="50000")], 2024, IDX)
        assert pd.isna(df.iloc[0]["contribution_amt"])

    def test_summing_contribution_amt_excludes_opposition_money(self):
        rows = [
            _pas2("1", tt="24K", amt="2500"),
            _pas2("2", tt="24A", amt="1000000"),   # spent to defeat them
            _pas2("3", tt="24E", amt="750000"),    # independent support
        ]
        df = C.build_contribution_table(rows, 2024, IDX)
        assert df["contribution_amt"].sum() == 2500.0
        assert df["transaction_amt"].sum() == 1752500.0  # the misleading number

    def test_refund_rows_stay_negative(self):
        df = C.build_contribution_table([_pas2("1", amt="-5000")], 2024, IDX)
        assert df.iloc[0]["contribution_amt"] == -5000.0

    def test_self_committee_is_flagged(self):
        df = C.build_contribution_table([_pas2("1", cmte_id="C00SELF")], 2024, IDX, {"C00SELF"})
        assert bool(df.iloc[0]["is_self_committee"]) is True

    def test_outside_committee_is_not_flagged(self):
        df = C.build_contribution_table([_pas2("1", cmte_id="C00OTHER")], 2024, IDX, {"C00SELF"})
        assert bool(df.iloc[0]["is_self_committee"]) is False

    def test_rows_without_sub_id_are_dropped(self):
        assert C.build_contribution_table([_pas2("")], 2024, IDX).empty

    def test_deduped_on_sub_id(self):
        df = C.build_contribution_table([_pas2("1"), _pas2("1")], 2024, IDX)
        assert len(df) == 1

    def test_ids_are_stable_across_runs(self):
        a = C.build_contribution_table([_pas2("999")], 2024, IDX)
        b = C.build_contribution_table([_pas2("999")], 2024, IDX)
        assert a.iloc[0]["fec_contribution_id"] == b.iloc[0]["fec_contribution_id"]

    def test_empty_input_keeps_schema(self):
        df = C.build_contribution_table([], 2024, IDX)
        assert list(df.columns) == C.FEC_CONTRIBUTION_COLS and df.empty


# =============================
# COMMITTEE / CANDIDATE TABLES
# =============================
def _cm(cmte_id="C00000059", name="ACME PAC", org="ACME CORP"):
    return {
        "CMTE_ID": cmte_id, "CMTE_NM": name, "TRES_NM": "T", "CMTE_ST1": "", "CMTE_ST2": "",
        "CMTE_CITY": "DC", "CMTE_ST": "DC", "CMTE_ZIP": "20001", "CMTE_DSGN": "B",
        "CMTE_TP": "Q", "CMTE_PTY_AFFILIATION": "", "CMTE_FILING_FREQ": "M",
        "ORG_TP": "C", "CONNECTED_ORG_NM": org, "CAND_ID": "",
    }


def _ccl(cand_id="H0MI02094", cmte_id="C00SELF"):
    return {
        "CAND_ID": cand_id, "CAND_ELECTION_YR": "2024", "FEC_ELECTION_YR": "2024",
        "CMTE_ID": cmte_id, "CMTE_TP": "H", "CMTE_DSGN": "P", "LINKAGE_ID": "1",
    }


class TestCommitteeTable:
    def test_only_wanted_committees_are_kept(self):
        df = C.build_committee_table([_cm("C1"), _cm("C2")], 2024, {"C1"})
        assert list(df["cmte_id"]) == ["C1"]

    def test_captures_the_sponsoring_org(self):
        df = C.build_committee_table([_cm(org="AMERICAN MEDICAL ASSOCIATION")], 2024, {"C00000059"})
        assert df.iloc[0]["connected_org_name"] == "AMERICAN MEDICAL ASSOCIATION"

    def test_links_to_the_fec_source_page(self):
        df = C.build_committee_table([_cm()], 2024, {"C00000059"})
        assert df.iloc[0]["source_url"] == "https://www.fec.gov/data/committee/C00000059/?cycle=2024"


class TestCandidateCommitteeTable:
    def test_returns_the_members_own_committee_ids(self):
        df, self_cmtes = C.build_candidate_committee_table([_ccl()], 2024, IDX)
        assert self_cmtes == {"C00SELF"}
        assert df.iloc[0]["fed_person_id"] == "pid-1"

    def test_untracked_candidate_is_ignored(self):
        df, self_cmtes = C.build_candidate_committee_table([_ccl(cand_id="H9XX")], 2024, IDX)
        assert df.empty and self_cmtes == set()


class TestPas2FieldSemantics:
    """
    In pas2 the FILER (cmte_id) is the donor and NAME is the payee — the candidate's
    own committee on a contribution, or a vendor on an independent expenditure.
    Treating NAME as the contributor made the donor view list members' own campaigns
    as their top donors.
    """

    def test_name_field_is_recorded_as_the_recipient(self):
        df = C.build_contribution_table(
            [_pas2("1", name="JOHN JAMES FOR CONGRESS, INC.")], 2024, IDX
        )
        assert df.iloc[0]["recipient_name"] == "JOHN JAMES FOR CONGRESS, INC."

    def test_contributor_name_is_not_taken_from_the_pas2_row(self):
        df = C.build_contribution_table([_pas2("1", name="JOHN JAMES FOR CONGRESS, INC.")], 2024, IDX)
        assert df.iloc[0]["contributor_name"] is None

    def test_address_fields_describe_the_recipient(self):
        df = C.build_contribution_table([_pas2("1")], 2024, IDX)
        row = df.iloc[0]
        assert row["recipient_city"] == "LANSING"
        assert row["recipient_state"] == "MI"

    def test_no_contributor_field_is_populated_from_the_payee(self):
        df = C.build_contribution_table([_pas2("1", name="SOME VENDOR LLC")], 2024, IDX)
        row = df.iloc[0]
        for col in ("contributor_name", "contributor_connected_org"):
            assert row[col] is None, col


class TestAttachCommitteeIdentity:
    def test_resolves_the_donor_from_the_committee_master(self):
        contrib = C.build_contribution_table([_pas2("1", cmte_id="C1", name="RECIPIENT CTTEE")], 2024, IDX)
        cmte = C.build_committee_table([_cm("C1", name="ACME PAC", org="ACME CORP")], 2024, {"C1"})
        out = C.attach_committee_identity(contrib, cmte)
        row = out.iloc[0]
        assert row["contributor_name"] == "ACME PAC"
        assert row["contributor_connected_org"] == "ACME CORP"
        assert row["recipient_name"] == "RECIPIENT CTTEE"  # kept, but never the donor

    def test_unconnected_pac_keeps_a_committee_name(self):
        """Plenty of PACs have no sponsoring org; the committee name is then the label."""
        contrib = C.build_contribution_table([_pas2("1", cmte_id="C1")], 2024, IDX)
        cmte = C.build_committee_table([_cm("C1", name="ABC PAC", org="")], 2024, {"C1"})
        out = C.attach_committee_identity(contrib, cmte)
        assert out.iloc[0]["contributor_name"] == "ABC PAC"
        assert out.iloc[0]["contributor_connected_org"] is None

    def test_missing_committee_leaves_donor_unresolved(self):
        contrib = C.build_contribution_table([_pas2("1", cmte_id="C9")], 2024, IDX)
        cmte = C.build_committee_table([_cm("C1")], 2024, {"C1"})
        out = C.attach_committee_identity(contrib, cmte)
        assert out.iloc[0]["contributor_name"] is None

    def test_does_not_match_across_cycles(self):
        contrib = C.build_contribution_table([_pas2("1", cmte_id="C1")], 2024, IDX)
        cmte = C.build_committee_table([_cm("C1", org="ACME")], 2022, {"C1"})
        out = C.attach_committee_identity(contrib, cmte)
        assert out.iloc[0]["contributor_connected_org"] is None

    def test_empty_frames_are_safe(self):
        empty = pd.DataFrame(columns=C.FEC_CONTRIBUTION_COLS)
        assert C.attach_committee_identity(empty, pd.DataFrame()).empty


# =============================
# SCHEMA INVARIANTS
# =============================
class TestSchemaInvariants:
    def test_every_table_has_a_natural_key(self):
        assert set(C.NATURAL_KEYS) == set(C.TABLE_COLS)

    def test_natural_keys_are_real_columns(self):
        for name, key in C.NATURAL_KEYS.items():
            assert set(key) <= set(C.TABLE_COLS[name]), name

    def test_contribution_is_keyed_on_the_fec_sub_id(self):
        """SUB_ID is FEC's own unique transaction id — a real external key, not ours."""
        assert C.NATURAL_KEYS["fec_contribution"] == ["sub_id"]

    def test_sort_order_columns_exist(self):
        for name in C.TABLE_COLS:
            C.sort_curated(name, pd.DataFrame(columns=C.TABLE_COLS[name]))


class TestMergeReuse:
    def test_merge_is_shared_with_the_federal_ingest(self, tmp_path, monkeypatch):
        """Reuses ingest_federal.merge_table rather than a third copy of upsert."""
        import ingest_federal as F

        monkeypatch.setattr(F, "CURATED_DIR", tmp_path)
        rows = C.build_contribution_table([_pas2("1"), _pas2("2")], 2024, IDX)
        rows.to_parquet(tmp_path / "fec_contribution.parquet", index=False)

        new = C.build_contribution_table([_pas2("3")], 2024, IDX)
        out = F.merge_table("fec_contribution", new, C.FEC_CONTRIBUTION_COLS, ["sub_id"])
        assert sorted(out["sub_id"]) == ["1", "2", "3"]
