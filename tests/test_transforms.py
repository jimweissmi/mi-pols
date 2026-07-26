"""
Unit coverage for the pure transforms in the ingest scripts.

Everything here runs offline against hand-built payloads — no API key, no network,
no touching data/. Fetchers and the SQLite/Parquet writers are deliberately out of
scope; the point is to pin the mapping and keying rules that decide what the curated
tables actually say.
"""
from __future__ import annotations

import pandas as pd
import pytest

import ingest_legiscan as L
import ingest_mi_votes as O


# =============================
# scalar helpers
# =============================
class TestCoalesce:
    def test_returns_first_non_empty(self):
        assert O.coalesce(None, "", "  ", "x", "y") == "x"

    def test_all_empty_is_none(self):
        assert O.coalesce(None, "", "   ") is None

    def test_zero_is_not_treated_as_empty(self):
        # 0 is a legitimate value (e.g. a vote count), unlike "" or None.
        assert O.coalesce(None, 0, 5) == 0


class TestParseDate:
    @pytest.mark.parametrize(
        "raw,expected",
        [
            ("2025-01-08", "2025-01-08"),
            ("2025-01-08T14:33:00Z", "2025-01-08"),
            (None, None),
            ("", None),
        ],
    )
    def test_truncates_to_iso_day(self, raw, expected):
        assert O.parse_date_yyyy_mm_dd(raw) == expected


class TestDistrictNumber:
    @pytest.mark.parametrize(
        "raw,expected",
        [
            ("HD-005", "5"),      # LegiScan House format, leading zeros stripped
            ("SD-012", "12"),
            ("5", "5"),
            ("District 7", "7"),
            (None, None),
            ("", None),
            ("at-large", None),   # no digits at all
        ],
    )
    def test_normalizes_to_bare_int_string(self, raw, expected):
        assert L.district_number(raw) == expected

    def test_matches_across_source_formats(self):
        # The whole point: LegiScan "HD-005" and OpenStates "5" must join.
        assert L.district_number("HD-005") == L.district_number("5")


class TestChamberFromId:
    @pytest.mark.parametrize(
        "chamber_id,chamber,expected",
        [
            (1, None, "lower"),
            (2, None, "upper"),
            ("1", None, "lower"),
            ("2", None, "upper"),
            (None, "House", "lower"),    # text fallback
            (None, "Senate", "upper"),
            (None, None, None),
            (None, "unknown", None),
        ],
    )
    def test_maps_chamber(self, chamber_id, chamber, expected):
        assert L._chamber_from_id(chamber_id, chamber) == expected


# =============================
# stable ids
# =============================
class TestStableId:
    def test_is_deterministic_across_calls(self):
        assert O.stable_id("bill", "legiscan", 123) == O.stable_id("bill", "legiscan", 123)

    def test_distinguishes_kind(self):
        assert O.stable_id("bill", "legiscan", 1) != O.stable_id("vote_event", "legiscan", 1)

    def test_distinguishes_source(self):
        assert O.stable_id("person", "legiscan", 1) != O.stable_id("person", "openstates", 1)

    def test_int_and_str_parts_agree(self):
        # External ids arrive as int from JSON and as str from Parquet; both must key
        # the same row or a merge would duplicate it.
        assert O.stable_id("bill", "legiscan", 123) == O.stable_id("bill", "legiscan", "123")

    def test_is_a_uuid5(self):
        assert O.stable_id("bill", "legiscan", 1)[14] == "5"


# =============================
# person spine + crosswalk
# =============================
def _os_person(pid: str, name: str, chamber: str, district: str) -> dict:
    return {
        "id": pid,
        "name": name,
        "given_name": name.split()[0],
        "family_name": name.split()[-1],
        "party": "Democratic",
        "current_role": {"org_classification": chamber, "district": district},
        "sources": [{"url": f"https://example.test/{pid}"}],
    }


def _ls_person(pid: int, name: str, role_id: int, district: str) -> dict:
    return {"people_id": pid, "name": name, "role_id": role_id, "district": district, "party": "D"}


class TestBuildPersonTable:
    def test_empty_input_keeps_full_schema(self):
        # Regression: this used to return a 0x0 frame, which silently reshaped every
        # downstream table instead of failing.
        df = O.build_person_table([])
        assert list(df.columns) == O.PERSON_COLS
        assert len(df) == 0

    def test_person_id_is_stable_across_rebuilds(self):
        people = [_os_person("ocd-person/abc", "Jane Roe", "lower", "5")]
        first = O.build_person_table(people)["person_id"].tolist()
        second = O.build_person_table(people)["person_id"].tolist()
        assert first == second

    def test_dedupes_on_external_id(self):
        p = _os_person("ocd-person/abc", "Jane Roe", "lower", "5")
        assert len(O.build_person_table([p, dict(p)])) == 1


class TestCrosswalk:
    def test_matches_on_chamber_and_district(self):
        os_people = [_os_person("ocd-person/abc", "Jane Roe", "lower", "5")]
        ls_index = L.build_legiscan_person_index([_ls_person(999, "Roe", 1, "HD-005")])

        df, mapping = L.build_person_table_with_crosswalk(os_people, ls_index)

        assert len(df) == 1, "matched legislator must not be duplicated"
        assert df.loc[0, "external_legiscan_person_id"] == "999"
        assert mapping[999] == df.loc[0, "person_id"]
        # The OpenStates spine detail survives the crosswalk.
        assert df.loc[0, "given_name"] == "Jane"
        assert df.loc[0, "source_url"] == "https://example.test/ocd-person/abc"

    def test_same_district_different_chamber_does_not_match(self):
        os_people = [_os_person("ocd-person/abc", "Jane Roe", "lower", "5")]
        ls_index = L.build_legiscan_person_index([_ls_person(999, "Roe", 2, "SD-005")])  # Senate

        df, mapping = L.build_person_table_with_crosswalk(os_people, ls_index)

        assert len(df) == 2, "a Senate district 5 is a different seat from House district 5"
        # The House member stays uncrosswalked; the Senator is appended separately.
        house = df[df["external_openstates_person_id"] == "ocd-person/abc"].iloc[0]
        assert pd.isna(house["external_legiscan_person_id"])
        senator = df[df["external_legiscan_person_id"] == "999"].iloc[0]
        assert senator["chamber"] == "upper"
        assert mapping[999] == senator["person_id"]

    def test_unmatched_legiscan_person_is_appended_with_stable_id(self):
        os_people = [_os_person("ocd-person/abc", "Jane Roe", "lower", "5")]
        ls_index = L.build_legiscan_person_index([_ls_person(999, "Nomatch", 1, "HD-77")])

        df, mapping = L.build_person_table_with_crosswalk(os_people, ls_index)
        again, _ = L.build_person_table_with_crosswalk(os_people, ls_index)

        assert len(df) == 2
        assert mapping[999] == O.stable_id("person", "legiscan", 999)
        assert df["person_id"].tolist() == again["person_id"].tolist()

    def test_column_order_is_pinned(self):
        os_people = [_os_person("ocd-person/abc", "Jane Roe", "lower", "5")]
        ls_index = L.build_legiscan_person_index([_ls_person(999, "Nomatch", 1, "HD-77")])
        df, _ = L.build_person_table_with_crosswalk(os_people, ls_index)
        assert list(df.columns) == L.PERSON_CROSSWALK_COLS

    def test_empty_spine_raises(self):
        ls_index = L.build_legiscan_person_index([_ls_person(999, "Roe", 1, "HD-005")])
        with pytest.raises(L.EmptySpineError, match="spine is empty"):
            L.build_person_table_with_crosswalk([], ls_index)

    def test_empty_spine_allowed_explicitly(self):
        ls_index = L.build_legiscan_person_index([_ls_person(999, "Roe", 1, "HD-005")])
        df, mapping = L.build_person_table_with_crosswalk([], ls_index, allow_missing_spine=True)
        assert len(df) == 1
        assert mapping[999] == df.loc[0, "person_id"]


class TestLegiScanPersonIndex:
    def test_role_id_maps_to_chamber(self):
        idx = L.build_legiscan_person_index(
            [_ls_person(1, "Rep", 1, "HD-1"), _ls_person(2, "Sen", 2, "SD-2")]
        )
        assert idx[1]["chamber"] == "lower"
        assert idx[2]["chamber"] == "upper"

    def test_falls_back_to_role_text(self):
        idx = L.build_legiscan_person_index(
            [{"people_id": 3, "name": "X", "role": "Senator", "district": "SD-3"}]
        )
        assert idx[3]["chamber"] == "upper"


# =============================
# vote tables
# =============================
def _bill_payload(bill_id: int, rc_id: int) -> dict:
    return {
        "bill_id": bill_id,
        "bill_number": "HB 1001",
        "title": "An Act",
        "url": "https://legiscan.test/bill",
        "session": {"session_name": "103rd Legislature"},
        "votes": [{"roll_call_id": rc_id}],
    }


def _rollcall_payload(rc_id: int, votes: list[dict]) -> dict:
    return {
        "roll_call_id": rc_id,
        "date": "2025-03-04",
        "desc": "Third Reading",
        "passed": 1,
        "yea": sum(1 for v in votes if v["vote_id"] == 1),
        "nay": sum(1 for v in votes if v["vote_id"] == 2),
        "nv": sum(1 for v in votes if v["vote_id"] == 3),
        "absent": sum(1 for v in votes if v["vote_id"] == 4),
        "chamber_id": 1,
        "votes": votes,
    }


@pytest.fixture
def vote_tables():
    ls_index = L.build_legiscan_person_index(
        [_ls_person(101, "Roe", 1, "HD-5"), _ls_person(102, "Doe", 1, "HD-6")]
    )
    ls_to_internal = {101: "person-a", 102: "person-b"}
    rc = _rollcall_payload(
        555, [{"people_id": 101, "vote_id": 1, "vote_text": "Yea"},
              {"people_id": 102, "vote_id": 2, "vote_text": "Nay"}]
    )
    return L.build_vote_tables([_bill_payload(7, 555)], {555: rc}, ls_to_internal, ls_index)


class TestBuildVoteTables:
    def test_shapes_and_schema(self, vote_tables):
        bill, event, cast = vote_tables
        assert (len(bill), len(event), len(cast)) == (1, 1, 2)
        assert list(bill.columns) == L.BILL_COLS
        assert list(event.columns) == L.VOTE_EVENT_COLS
        assert list(cast.columns) == L.VOTE_CAST_COLS

    def test_vote_id_maps_to_position(self, vote_tables):
        _, _, cast = vote_tables
        assert dict(zip(cast["external_legiscan_person_id"], cast["position"])) == {
            "101": "yes",
            "102": "no",
        }

    def test_all_four_vote_ids_map(self):
        assert L.VOTE_ID_TO_POSITION == {1: "yes", 2: "no", 3: "not_voting", 4: "absent"}

    def test_unknown_vote_id_falls_back_to_vote_text(self):
        ls_index = L.build_legiscan_person_index([_ls_person(101, "Roe", 1, "HD-5")])
        rc = _rollcall_payload(555, [{"people_id": 101, "vote_id": 99, "vote_text": "Yea"}])
        _, _, cast = L.build_vote_tables([_bill_payload(7, 555)], {555: rc}, {101: "p"}, ls_index)
        assert cast.loc[0, "position"] == "yes"

    def test_counts_match_the_casts(self, vote_tables):
        _, event, cast = vote_tables
        assert event.loc[0, "counts_yes"] == (cast["position"] == "yes").sum()
        assert event.loc[0, "counts_no"] == (cast["position"] == "no").sum()

    def test_cast_carries_its_own_natural_key(self, vote_tables):
        _, event, cast = vote_tables
        # (roll call, legislator) must be recoverable without the surrogate.
        assert set(cast["external_legiscan_rollcall_id"]) == {"555"}
        assert cast["vote_event_id"].unique().tolist() == [event.loc[0, "vote_event_id"]]

    def test_ids_are_stable_across_runs(self, vote_tables):
        bill, event, cast = vote_tables
        assert bill.loc[0, "bill_id"] == O.stable_id("bill", "legiscan", 7)
        assert event.loc[0, "vote_event_id"] == O.stable_id("vote_event", "legiscan", 555)
        assert set(cast["vote_cast_id"]) == {
            O.stable_id("vote_cast", "legiscan", 555, 101),
            O.stable_id("vote_cast", "legiscan", 555, 102),
        }

    def test_shared_rollcall_is_not_double_counted(self):
        """Two bills referencing one roll call must yield one vote_event."""
        ls_index = L.build_legiscan_person_index([_ls_person(101, "Roe", 1, "HD-5")])
        rc = _rollcall_payload(555, [{"people_id": 101, "vote_id": 1, "vote_text": "Yea"}])
        bills = [_bill_payload(7, 555), _bill_payload(8, 555)]
        bill, event, cast = L.build_vote_tables(bills, {555: rc}, {101: "p"}, ls_index)
        assert len(bill) == 2
        assert len(event) == 1
        assert len(cast) == 1

    def test_missing_rollcall_payload_is_skipped(self):
        ls_index = L.build_legiscan_person_index([_ls_person(101, "Roe", 1, "HD-5")])
        bill, event, cast = L.build_vote_tables([_bill_payload(7, 555)], {}, {101: "p"}, ls_index)
        assert len(bill) == 1 and len(event) == 0 and len(cast) == 0

    def test_passed_flag_maps_to_result(self):
        ls_index = L.build_legiscan_person_index([_ls_person(101, "Roe", 1, "HD-5")])
        rc = _rollcall_payload(555, [{"people_id": 101, "vote_id": 2, "vote_text": "Nay"}])
        rc["passed"] = 0
        _, event, _ = L.build_vote_tables([_bill_payload(7, 555)], {555: rc}, {101: "p"}, ls_index)
        assert event.loc[0, "result"] == "fail"


# =============================
# incremental merge
# =============================
def _cast_row(rc_id: str, person: str, position: str) -> dict:
    return {
        "vote_cast_id": O.stable_id("vote_cast", "legiscan", rc_id, person),
        "vote_event_id": O.stable_id("vote_event", "legiscan", rc_id),
        "external_legiscan_rollcall_id": rc_id,
        "person_id": f"p-{person}",
        "external_legiscan_person_id": person,
        "voter_name": f"Member {person}",
        "position": position,
        "vote_text_raw": position,
        "source": "legiscan",
        "retrieved_at": "2026-07-25T00:00:00+00:00",
    }


@pytest.fixture
def curated_tmp(tmp_path, monkeypatch):
    """Point the merge helpers at a temp curated dir so tests never touch data/."""
    monkeypatch.setattr(L, "CURATED_DIR", tmp_path)
    return tmp_path


class TestUpsert:
    def test_no_stored_file_returns_new_rows(self, curated_tmp):
        new = pd.DataFrame([_cast_row("1", "101", "yes")])
        assert len(L.upsert("vote_cast", new)) == 1

    def test_partial_run_extends_rather_than_truncates(self, curated_tmp):
        """The --max-bills regression: a capped run must not shrink stored coverage."""
        stored = pd.DataFrame([_cast_row("1", "101", "yes"), _cast_row("1", "102", "no")])
        stored.to_parquet(curated_tmp / "vote_cast.parquet", index=False)

        new = pd.DataFrame([_cast_row("2", "101", "yes")])
        merged = L.upsert("vote_cast", new)

        assert len(merged) == 3
        assert set(merged["external_legiscan_rollcall_id"]) == {"1", "2"}

    def test_rerun_of_same_rows_is_idempotent(self, curated_tmp):
        rows = pd.DataFrame([_cast_row("1", "101", "yes"), _cast_row("1", "102", "no")])
        rows.to_parquet(curated_tmp / "vote_cast.parquet", index=False)
        assert len(L.upsert("vote_cast", rows)) == 2

    def test_corrected_row_replaces_the_stored_one(self, curated_tmp):
        pd.DataFrame([_cast_row("1", "101", "yes")]).to_parquet(
            curated_tmp / "vote_cast.parquet", index=False
        )
        merged = L.upsert("vote_cast", pd.DataFrame([_cast_row("1", "101", "no")]))
        assert len(merged) == 1
        assert merged.loc[0, "position"] == "no", "this run's version must win"

    def test_stored_table_without_natural_key_is_refused(self, curated_tmp):
        legacy = pd.DataFrame([{"vote_cast_id": "x", "vote_event_id": "y", "person_id": "z"}])
        legacy.to_parquet(curated_tmp / "vote_cast.parquet", index=False)
        with pytest.raises(RuntimeError, match="predates the natural-key schema"):
            L.upsert("vote_cast", pd.DataFrame([_cast_row("1", "101", "yes")]))


class TestNormalizeIds:
    def test_rekeys_legacy_random_surrogates(self):
        """Rows written by the old uuid4 scheme must migrate onto derived ids."""
        bill = pd.DataFrame([{"bill_id": "random-junk", "external_legiscan_bill_id": "7"}])
        event = pd.DataFrame(
            [{"vote_event_id": "random-junk", "external_legiscan_rollcall_id": "555"}]
        )
        cast = pd.DataFrame(
            [{
                "vote_cast_id": "random-junk",
                "vote_event_id": "random-junk",
                "external_legiscan_rollcall_id": "555",
                "person_id": "stale",
                "external_legiscan_person_id": "101",
            }]
        )

        bill, event, cast = L.normalize_ids(bill, event, cast, {101: "person-a"})

        assert bill.loc[0, "bill_id"] == O.stable_id("bill", "legiscan", "7")
        assert event.loc[0, "vote_event_id"] == O.stable_id("vote_event", "legiscan", "555")
        assert cast.loc[0, "vote_cast_id"] == O.stable_id("vote_cast", "legiscan", "555", "101")
        # the cast is re-pointed at the rebuilt event and the current person spine
        assert cast.loc[0, "vote_event_id"] == event.loc[0, "vote_event_id"]
        assert cast.loc[0, "person_id"] == "person-a"

    def test_keeps_existing_person_id_when_roster_lacks_the_member(self):
        cast = pd.DataFrame(
            [{
                "vote_cast_id": "x",
                "vote_event_id": "y",
                "external_legiscan_rollcall_id": "555",
                "person_id": "previously-resolved",
                "external_legiscan_person_id": "999",
            }]
        )
        empty = pd.DataFrame(columns=["bill_id", "external_legiscan_bill_id"])
        empty_ev = pd.DataFrame(columns=["vote_event_id", "external_legiscan_rollcall_id"])
        _, _, cast = L.normalize_ids(empty, empty_ev, cast, {})
        assert cast.loc[0, "person_id"] == "previously-resolved", \
            "a partial roster must not blank an already-resolved link"
