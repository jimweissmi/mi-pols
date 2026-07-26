"""
Offline tests for the federal ingest's pure transforms.

No network, no API key, no writes outside tmp_path — same contract as
test_transforms.py. Imports src/ modules by bare name via conftest.py.
"""
from __future__ import annotations

import json

import pandas as pd
import pytest

import ingest_federal as F


# =============================
# CONGRESS <-> YEAR ARITHMETIC
# =============================
class TestCongressArithmetic:
    @pytest.mark.parametrize(
        "congress, start, end",
        [(119, 2025, 2026), (118, 2023, 2024), (110, 2007, 2008), (1, 1789, 1790)],
    )
    def test_congress_year_bounds(self, congress, start, end):
        assert F.congress_start_year(congress) == start
        assert F.congress_end_year(congress) == end

    @pytest.mark.parametrize(
        "year, congress",
        [(2025, 119), (2026, 119), (2024, 118), (2023, 118), (2007, 110), (2008, 110)],
    )
    def test_both_years_of_a_congress_map_to_it(self, year, congress):
        assert F.congress_for_year(year) == congress

    def test_roundtrips_with_start_year(self):
        for c in range(100, 125):
            assert F.congress_for_year(F.congress_start_year(c)) == c
            assert F.congress_for_year(F.congress_end_year(c)) == c

    @pytest.mark.parametrize("congress, cycle", [(119, 2024), (118, 2022), (110, 2006)])
    def test_fec_cycle_is_the_preceding_election(self, congress, cycle):
        """The 119th (2025-26) was elected Nov 2024, so its money is the 2024 cycle."""
        assert F.fec_cycle_for_congress(congress) == cycle

    def test_fec_cycle_is_always_even(self):
        for c in range(100, 125):
            assert F.fec_cycle_for_congress(c) % 2 == 0


# =============================
# CAST CODES
# =============================
class TestCastCodes:
    @pytest.mark.parametrize("code", [1, 2, 3])
    def test_yea_family_maps_to_yes(self, code):
        assert F.CAST_CODE_TO_POSITION[code] == "yes"

    @pytest.mark.parametrize("code", [4, 5, 6])
    def test_nay_family_maps_to_no(self, code):
        assert F.CAST_CODE_TO_POSITION[code] == "no"

    def test_present_and_not_voting_are_distinct(self):
        assert F.CAST_CODE_TO_POSITION[7] == "present"
        assert F.CAST_CODE_TO_POSITION[9] == "not_voting"

    def test_zero_is_not_a_position(self):
        """cast_code 0 means 'not a member yet' — treating it as an abstention would
        make every member look absent for every vote before they were sworn in."""
        assert F.NOT_A_MEMBER_CAST_CODE == 0
        assert 0 not in F.CAST_CODE_TO_POSITION

    def test_positions_share_the_state_pipeline_vocabulary(self):
        assert {"yes", "no"} <= set(F.CAST_CODE_TO_POSITION.values())


# =============================
# BILL NUMBER PARSING
# =============================
class TestParseBillNumber:
    @pytest.mark.parametrize(
        "raw, expected",
        [
            ("HR2", ("HR", 2)),
            ("S 1", ("S", 1)),
            ("HRES188", ("HRES", 188)),
            ("H.R. 3076", ("HR", 3076)),
            ("hr2", ("HR", 2)),
            ("SJRES12", ("SJRES", 12)),
        ],
    )
    def test_parses_common_forms(self, raw, expected):
        assert F.parse_bill_number(raw) == expected

    @pytest.mark.parametrize("raw", [None, "", "   ", float("nan"), "QUORUM", "1234", "HR"])
    def test_procedural_rollcalls_degrade_quietly(self, raw):
        """Most roll calls carry no bill at all; this must not raise."""
        assert F.parse_bill_number(raw) == (None, None)


class TestBillUrl:
    def test_builds_congress_gov_deep_link(self):
        url = F.congress_gov_bill_url(119, "HR", 2)
        assert url == "https://www.congress.gov/bill/119th-congress/house-bill/2"

    def test_senate_resolution_slug(self):
        assert "senate-resolution/45" in F.congress_gov_bill_url(118, "SRES", 45)

    def test_unknown_type_falls_back_to_search(self):
        assert F.congress_gov_bill_url(118, "XYZ", 9).startswith("https://www.congress.gov/search")

    def test_nomination_uses_the_nomination_path_not_the_bill_path(self):
        """PN is a presidential nomination, not legislation — /bill/ would 404."""
        assert F.congress_gov_bill_url(119, "PN", 55) == (
            "https://www.congress.gov/nomination/119th-congress/55"
        )

    def test_treaty_document_uses_the_treaty_path(self):
        assert F.congress_gov_bill_url(116, "TREATYDOC", 3) == (
            "https://www.congress.gov/treaty-document/116th-congress/3"
        )


# =============================
# BILLSTATUS PARSING
# =============================
def _billstatus(titles=None, bill_title="Fallback title", policy="Commemorations",
                sponsor="E000285", introduced="2007-09-18"):
    items = "".join(
        f"<item><titleType>{t}</titleType><title>{v}</title></item>" for t, v in (titles or [])
    )
    return (
        "<billStatus><bill>"
        f"<number>47</number><type>SCONRES</type><congress>110</congress>"
        f"<introducedDate>{introduced}</introducedDate>"
        f"<sponsors><item><bioguideId>{sponsor}</bioguideId></item></sponsors>"
        f"<policyArea><name>{policy}</name></policyArea>"
        f"<title>{bill_title}</title><titles>{items}</titles>"
        "</bill></billStatus>"
    ).encode()


class TestParseBillstatus:
    def test_extracts_the_display_fields(self):
        got = F.parse_billstatus_xml(_billstatus(titles=[("Display Title", "A resolution")]))
        assert got["title"] == "A resolution"
        assert got["policy_area"] == "Commemorations"
        assert got["sponsor_bioguide_id"] == "E000285"
        assert got["introduced_date"] == "2007-09-18"

    def test_display_title_wins_over_official_title(self):
        got = F.parse_billstatus_xml(
            _billstatus(titles=[("Official Title as Introduced", "Official"), ("Display Title", "Display")])
        )
        assert got["title"] == "Display"
        assert got["title_source"] == "Display Title"

    def test_falls_back_to_official_title(self):
        got = F.parse_billstatus_xml(_billstatus(titles=[("Official Title as Introduced", "Official")]))
        assert got["title"] == "Official"
        assert got["title_source"] == "Official Title as Introduced"

    def test_falls_back_to_bill_level_title(self):
        got = F.parse_billstatus_xml(_billstatus(titles=[], bill_title="Bill level"))
        assert got["title"] == "Bill level"
        assert got["title_source"] == "billStatus/bill/title"

    def test_records_the_title_provenance(self):
        """Which title we showed is itself sourced information."""
        got = F.parse_billstatus_xml(_billstatus(titles=[("Display Title", "X")]))
        assert got["title_source"] in F._TITLE_TYPE_PRIORITY

    def test_malformed_xml_does_not_abort_the_run(self):
        assert F.parse_billstatus_xml(b"<billStatus><bill>truncated") == {}

    def test_xml_without_a_bill_node_is_empty(self):
        assert F.parse_billstatus_xml(b"<billStatus></billStatus>") == {}


class TestNonBillTypes:
    def test_nominations_and_treaties_are_flagged_as_non_legislation(self):
        assert F.NON_BILL_TYPES == {"PN", "TREATYDOC"}

    def test_enrich_skips_non_bill_types_without_network(self, monkeypatch):
        """PN/TREATYDOC have no BILLSTATUS archive; enrichment must not try to fetch one."""
        calls = []

        class _NoFetch(F.Downloader):
            def fetch(self, url, dest, label, stream=False):
                calls.append(url)
                return None

        df = pd.DataFrame(
            [{"congress": 119, "bill_type": "PN", "bill_num": 55, "bill_number": "PN55"},
             {"congress": 119, "bill_type": "TREATYDOC", "bill_num": 3, "bill_number": "TREATYDOC3"}]
        )
        out = F.enrich_bills(df, _NoFetch(), verbose=False)
        assert calls == []
        assert out["title"].isna().all()

    def test_enrich_on_empty_frame_is_a_noop(self):
        empty = pd.DataFrame(columns=F.FED_BILL_COLS)
        assert F.enrich_bills(empty, F.Downloader(), verbose=False).empty


class TestRollcallSourceUrl:
    def test_house_points_at_the_clerk(self):
        url = F.rollcall_source_url(119, "lower", 7, 1, "2025-01-15")
        assert url == "https://clerk.house.gov/evs/2025/roll007.xml"

    def test_senate_points_at_senate_gov_with_padded_number(self):
        url = F.rollcall_source_url(119, "upper", 12, 1, "2025-01-15")
        assert "vote1191/vote_119_1_00012.htm" in url

    def test_missing_inputs_yield_no_link_rather_than_a_broken_one(self):
        assert F.rollcall_source_url(119, "lower", 7, 1, None) is None
        assert F.rollcall_source_url(119, "upper", 7, None, "2025-01-15") is None


# =============================
# PERSON SPINE
# =============================
def _legislator(bioguide, last, terms, icpsr=None, fec=None):
    return {
        "id": {
            "bioguide": bioguide,
            "icpsr": icpsr,
            "fec": fec or [],
            "opensecrets": "N00000001",
            "govtrack": 400001,
        },
        "name": {"first": "Test", "last": last, "official_full": f"Test {last}"},
        "terms": terms,
    }


def _term(type_, state, start, end, party="Democrat", district=None):
    t = {"type": type_, "state": state, "start": start, "end": end, "party": party}
    if district is not None:
        t["district"] = district
    return t


class TestBuildFedPersonTables:
    def test_filters_to_state_and_congress_window(self):
        people = [
            _legislator("A000001", "Michigander", [_term("rep", "MI", "2025-01-03", "2027-01-03", district=4)]),
            _legislator("B000002", "Ohioan", [_term("rep", "OH", "2025-01-03", "2027-01-03", district=1)]),
            _legislator("C000003", "Oldtimer", [_term("rep", "MI", "1995-01-03", "1997-01-03", district=1)]),
        ]
        person, term = F.build_fed_person_tables(people, [119], state="MI")
        assert list(person["bioguide_id"]) == ["A000001"]
        assert list(term["congress"]) == [119]

    def test_empty_input_keeps_full_schema(self):
        person, term = F.build_fed_person_tables([], [119])
        assert list(person.columns) == F.FED_PERSON_COLS
        assert list(term.columns) == F.FED_TERM_COLS
        assert person.empty and term.empty

    def test_one_term_row_per_congress_served(self):
        people = [
            _legislator(
                "A000001",
                "Longserver",
                [
                    _term("rep", "MI", "2021-01-03", "2023-01-03", district=8),
                    _term("rep", "MI", "2023-01-03", "2025-01-03", district=8),
                    _term("rep", "MI", "2025-01-03", "2027-01-03", district=8),
                ],
            )
        ]
        _, term = F.build_fed_person_tables(people, [117, 118, 119])
        assert sorted(term["congress"]) == [117, 118, 119]

    def test_term_ending_jan_3_does_not_leak_into_the_next_congress(self):
        """A term ending 2027-01-03 closes the 119th; it must not add a 120th row."""
        people = [_legislator("A000001", "X", [_term("rep", "MI", "2025-01-03", "2027-01-03", district=1)])]
        _, term = F.build_fed_person_tables(people, [119, 120])
        assert sorted(term["congress"]) == [119]

    def test_person_holds_latest_snapshot_terms_hold_history(self):
        """Party/chamber/district change over 20 years, so the mutable facts belong
        on fed_term and only the newest snapshot on fed_person."""
        people = [
            _legislator(
                "A000001",
                "Switcher",
                [
                    _term("rep", "MI", "2021-01-03", "2023-01-03", party="Republican", district=3),
                    _term("sen", "MI", "2025-01-03", "2031-01-03", party="Democrat"),
                ],
            )
        ]
        person, term = F.build_fed_person_tables(people, [117, 118, 119])
        row = person.iloc[0]
        assert row["latest_chamber"] == "upper"
        assert row["latest_party"] == "Democrat"
        assert row["first_congress"] == 117 and row["last_congress"] == 119
        assert set(term[term["congress"] == 117]["party"]) == {"Republican"}

    def test_chamber_uses_the_state_pipeline_vocabulary(self):
        people = [
            _legislator("A000001", "Rep", [_term("rep", "MI", "2025-01-03", "2027-01-03", district=1)]),
            _legislator("B000002", "Sen", [_term("sen", "MI", "2025-01-03", "2031-01-03")]),
        ]
        person, _ = F.build_fed_person_tables(people, [119])
        assert set(person["latest_chamber"]) == {"lower", "upper"}

    def test_senator_has_null_district(self):
        people = [_legislator("A000001", "Sen", [_term("sen", "MI", "2025-01-03", "2031-01-03")])]
        _, term = F.build_fed_person_tables(people, [119])
        assert term.iloc[0]["district"] is None

    def test_fec_ids_are_preserved_for_phase_3(self):
        people = [
            _legislator(
                "A000001", "X",
                [_term("rep", "MI", "2025-01-03", "2027-01-03", district=4)],
                fec=["H0MI02094", "H8MI02123"],
            )
        ]
        person, _ = F.build_fed_person_tables(people, [119])
        assert json.loads(person.iloc[0]["fec_candidate_ids"]) == ["H0MI02094", "H8MI02123"]

    def test_term_carries_the_fec_cycle_bridge(self):
        people = [_legislator("A000001", "X", [_term("rep", "MI", "2025-01-03", "2027-01-03", district=4)])]
        _, term = F.build_fed_person_tables(people, [119])
        assert term.iloc[0]["fec_cycle"] == 2024

    def test_ids_are_stable_across_rebuilds(self):
        people = [_legislator("A000001", "X", [_term("rep", "MI", "2025-01-03", "2027-01-03", district=4)])]
        a_person, a_term = F.build_fed_person_tables(people, [119])
        b_person, b_term = F.build_fed_person_tables(people, [119])
        assert a_person.iloc[0]["fed_person_id"] == b_person.iloc[0]["fed_person_id"]
        assert a_term.iloc[0]["fed_term_id"] == b_term.iloc[0]["fed_term_id"]

    def test_legislator_without_bioguide_is_skipped(self):
        people = [{"id": {}, "name": {"last": "X"}, "terms": [_term("rep", "MI", "2025-01-03", "2027-01-03")]}]
        person, _ = F.build_fed_person_tables(people, [119])
        assert person.empty


# =============================
# ICPSR CROSSWALK
# =============================
class TestIcpsrCrosswalk:
    def _person_df(self, rows):
        return pd.DataFrame(rows, columns=["fed_person_id", "bioguide_id", "icpsr_id"]).reindex(
            columns=F.FED_PERSON_COLS
        ).assign(
            fed_person_id=[r[0] for r in rows],
            bioguide_id=[r[1] for r in rows],
            icpsr_id=[r[2] for r in rows],
        )

    def test_matches_on_icpsr_directly(self):
        person = self._person_df([("pid-1", "A000001", 21142)])
        cw = F.build_icpsr_crosswalk(person, pd.DataFrame())
        assert cw == {21142: "pid-1"}

    def test_falls_back_to_bioguide_when_icpsr_is_missing(self):
        """congress-legislators lacks icpsr for some members; Voteview's member file
        carries bioguide. Neither path alone resolves every cast."""
        person = self._person_df([("pid-1", "A000001", None)])
        members = pd.DataFrame({"icpsr": [99999], "bioguide_id": ["A000001"]})
        cw = F.build_icpsr_crosswalk(person, members)
        assert cw == {99999: "pid-1"}

    def test_direct_icpsr_wins_over_bioguide_fallback(self):
        person = self._person_df([("pid-1", "A000001", 21142)])
        members = pd.DataFrame({"icpsr": [21142], "bioguide_id": ["A000001"]})
        cw = F.build_icpsr_crosswalk(person, members)
        assert cw == {21142: "pid-1"}

    def test_unknown_bioguide_is_not_crosswalked(self):
        person = self._person_df([("pid-1", "A000001", None)])
        members = pd.DataFrame({"icpsr": [55555], "bioguide_id": ["Z999999"]})
        assert F.build_icpsr_crosswalk(person, members) == {}


# =============================
# VOTE TABLES
# =============================
@pytest.fixture
def rollcalls():
    return pd.DataFrame(
        [
            {"congress": 119, "chamber": "House", "rollnumber": 1, "date": "2025-01-03",
             "session": 1, "clerk_rollnumber": 1, "yea_count": 220, "nay_count": 200,
             "bill_number": "HR2", "vote_result": "Passed", "vote_desc": "On Passage",
             "vote_question": "On Passage", "dtl_desc": "TO PASS H.R. 2."},
            {"congress": 119, "chamber": "House", "rollnumber": 2, "date": "2025-01-04",
             "session": 1, "clerk_rollnumber": 2, "yea_count": 300, "nay_count": 100,
             "bill_number": "HR2", "vote_result": "Agreed to", "vote_desc": "On Motion",
             "vote_question": "On Motion", "dtl_desc": ""},
            {"congress": 119, "chamber": "House", "rollnumber": 3, "date": "2025-01-05",
             "session": 1, "clerk_rollnumber": 3, "yea_count": 400, "nay_count": 20,
             "bill_number": "", "vote_result": "Agreed to", "vote_desc": "Quorum Call",
             "vote_question": "", "dtl_desc": "QUORUM"},
            # Voteview carries a "President" pseudo-chamber for CQ presidential positions.
            {"congress": 119, "chamber": "President", "rollnumber": 1, "date": "2025-01-03",
             "session": 1, "clerk_rollnumber": 1, "yea_count": 0, "nay_count": 0,
             "bill_number": "HR2", "vote_result": "", "vote_desc": "", "vote_question": "", "dtl_desc": ""},
        ]
    )


@pytest.fixture
def votes():
    return pd.DataFrame(
        [
            {"congress": 119, "chamber": "House", "rollnumber": 1, "icpsr": 21142, "cast_code": 1},
            {"congress": 119, "chamber": "House", "rollnumber": 1, "icpsr": 21143, "cast_code": 6},
            # Not in the crosswalk — a member from another state.
            {"congress": 119, "chamber": "House", "rollnumber": 1, "icpsr": 88888, "cast_code": 1},
            # cast_code 0 => not a member for this vote.
            {"congress": 119, "chamber": "House", "rollnumber": 2, "icpsr": 21142, "cast_code": 0},
            {"congress": 119, "chamber": "House", "rollnumber": 2, "icpsr": 21143, "cast_code": 9},
        ]
    )


@pytest.fixture
def built(rollcalls, votes):
    return F.build_fed_vote_tables(
        rollcalls,
        votes,
        icpsr_to_person={21142: "pid-1", 21143: "pid-2"},
        icpsr_to_bioguide={21142: "A000001", 21143: "B000002"},
        icpsr_to_name={21142: "SMITH, John", 21143: "JONES, Ann"},
    )


class TestBuildFedVoteTables:
    def test_shapes_and_schema(self, built):
        bill, event, cast = built
        assert list(bill.columns) == F.FED_BILL_COLS
        assert list(event.columns) == F.FED_VOTE_EVENT_COLS
        assert list(cast.columns) == F.FED_VOTE_CAST_COLS

    def test_president_pseudo_chamber_is_excluded(self, built):
        _, event, _ = built
        assert len(event) == 3
        assert set(event["chamber"]) == {"lower"}

    def test_every_rollcall_is_kept_as_an_event(self, built):
        """Chamber totals are what let a member's vote be read against the chamber."""
        _, event, _ = built
        assert sorted(event["rollnumber"]) == [1, 2, 3]
        assert event.set_index("rollnumber").loc[1, "counts_yes"] == 220

    def test_only_delegation_casts_are_stored(self, built):
        _, _, cast = built
        assert set(cast["icpsr_id"]) == {21142, 21143}

    def test_cast_code_zero_is_not_stored_as_a_cast(self, built):
        _, _, cast = built
        pair = cast[(cast["rollnumber"] == 2) & (cast["icpsr_id"] == 21142)]
        assert pair.empty

    def test_positions_map_from_cast_codes(self, built):
        _, _, cast = built
        by_key = {(r["rollnumber"], r["icpsr_id"]): r["position"] for _, r in cast.iterrows()}
        assert by_key[(1, 21142)] == "yes"
        assert by_key[(1, 21143)] == "no"
        assert by_key[(2, 21143)] == "not_voting"

    def test_bill_is_deduped_and_counts_its_rollcalls(self, built):
        bill, _, _ = built
        assert len(bill) == 1
        assert bill.iloc[0]["bill_number"] == "HR2"
        assert bill.iloc[0]["vote_count"] == 2  # rollcalls 1 and 2, not the quorum call

    def test_procedural_rollcall_has_no_bill(self, built):
        _, event, _ = built
        row = event[event["rollnumber"] == 3].iloc[0]
        assert row["fed_bill_id"] is None
        assert row["bill_number"] is None

    def test_cast_carries_its_own_natural_key(self, built):
        _, _, cast = built
        for col in ("congress", "chamber", "rollnumber", "icpsr_id"):
            assert cast[col].notna().all()

    def test_casts_join_to_their_event(self, built):
        _, event, cast = built
        assert cast["fed_vote_event_id"].isin(event["fed_vote_event_id"]).all()

    def test_ids_are_stable_across_runs(self, rollcalls, votes, built):
        again = F.build_fed_vote_tables(
            rollcalls, votes,
            icpsr_to_person={21142: "pid-1", 21143: "pid-2"},
            icpsr_to_bioguide={21142: "A000001", 21143: "B000002"},
            icpsr_to_name={21142: "SMITH, John", 21143: "JONES, Ann"},
        )
        for a, b in zip(built, again):
            id_col = [c for c in a.columns if c.endswith("_id")][0]
            assert list(a[id_col]) == list(b[id_col])

    def test_motion_text_prefers_the_short_description(self, built):
        _, event, _ = built
        assert event[event["rollnumber"] == 3].iloc[0]["motion_text"] == "Quorum Call"

    def test_motion_text_falls_back_to_long_description(self):
        """Voteview leaves vote_desc blank on plenty of older roll calls; dtl_desc is
        then the only text there is, so the field must not come back null."""
        rc = pd.DataFrame(
            [{"congress": 110, "chamber": "House", "rollnumber": 9, "date": "2007-02-01",
              "session": 1, "clerk_rollnumber": 9, "yea_count": 1, "nay_count": 0,
              "bill_number": "", "vote_result": "", "vote_desc": "",
              "vote_question": "", "dtl_desc": "TO PASS H.R. 8."}]
        )
        _, event, _ = F.build_fed_vote_tables(
            rc, pd.DataFrame(columns=["congress", "chamber", "rollnumber", "icpsr", "cast_code"]),
            {}, {}, {},
        )
        assert event.iloc[0]["motion_text"] == "TO PASS H.R. 8."

    def test_empty_input_keeps_full_schema(self):
        bill, event, cast = F.build_fed_vote_tables(
            pd.DataFrame(columns=["congress", "chamber", "rollnumber"]),
            pd.DataFrame(columns=["congress", "chamber", "rollnumber", "icpsr", "cast_code"]),
            {}, {}, {},
        )
        assert list(bill.columns) == F.FED_BILL_COLS
        assert list(event.columns) == F.FED_VOTE_EVENT_COLS
        assert list(cast.columns) == F.FED_VOTE_CAST_COLS


# =============================
# UPSERT
# =============================
@pytest.fixture
def curated_tmp(tmp_path, monkeypatch):
    monkeypatch.setattr(F, "CURATED_DIR", tmp_path)
    return tmp_path


def _event(congress, rollnumber, motion="On Passage"):
    row = {c: None for c in F.FED_VOTE_EVENT_COLS}
    row.update(
        {
            "fed_vote_event_id": F.stable_id("fed_vote_event", congress, "lower", rollnumber),
            "congress": congress,
            "chamber": "lower",
            "rollnumber": rollnumber,
            "motion_text": motion,
        }
    )
    return row


class TestUpsert:
    def test_no_stored_file_returns_new_rows(self, curated_tmp):
        out = F.upsert("fed_vote_event", pd.DataFrame([_event(119, 1)]))
        assert len(out) == 1

    def test_narrow_run_extends_rather_than_truncates(self, curated_tmp):
        """--start-congress 118 must not shrink a stored 10-Congress backfill."""
        stored = pd.DataFrame([_event(110, 1), _event(111, 1), _event(112, 1)])
        stored.to_parquet(curated_tmp / "fed_vote_event.parquet", index=False)
        out = F.upsert("fed_vote_event", pd.DataFrame([_event(119, 1)]))
        assert len(out) == 4
        assert sorted(out["congress"]) == [110, 111, 112, 119]

    def test_rerun_of_same_rows_is_idempotent(self, curated_tmp):
        rows = pd.DataFrame([_event(119, 1), _event(119, 2)])
        rows.to_parquet(curated_tmp / "fed_vote_event.parquet", index=False)
        assert len(F.upsert("fed_vote_event", rows)) == 2

    def test_corrected_row_replaces_the_stored_one(self, curated_tmp):
        pd.DataFrame([_event(119, 1, motion="OLD")]).to_parquet(
            curated_tmp / "fed_vote_event.parquet", index=False
        )
        out = F.upsert("fed_vote_event", pd.DataFrame([_event(119, 1, motion="NEW")]))
        assert len(out) == 1
        assert out.iloc[0]["motion_text"] == "NEW"

    def test_stored_table_without_its_natural_key_is_refused(self, curated_tmp):
        pd.DataFrame([{"fed_vote_event_id": "x", "motion_text": "y"}]).to_parquet(
            curated_tmp / "fed_vote_event.parquet", index=False
        )
        with pytest.raises(RuntimeError, match="natural key"):
            F.upsert("fed_vote_event", pd.DataFrame([_event(119, 1)]))

    def test_cast_key_separates_members_on_the_same_rollcall(self, curated_tmp):
        def cast(icpsr, position):
            row = {c: None for c in F.FED_VOTE_CAST_COLS}
            row.update({"congress": 119, "chamber": "lower", "rollnumber": 1,
                        "icpsr_id": icpsr, "position": position})
            return row

        out = F.upsert("fed_vote_cast", pd.DataFrame([cast(1, "yes"), cast(2, "no")]))
        assert len(out) == 2


def _bill(congress, number, title=None, policy=None, vote_count=1):
    row = {c: None for c in F.FED_BILL_COLS}
    row.update(
        {
            "fed_bill_id": F.stable_id("fed_bill", congress, number),
            "congress": congress,
            "bill_number": number,
            "bill_type": "HR",
            "bill_num": int(number[2:]),
            "vote_count": vote_count,
            "title": title,
            "policy_area": policy,
        }
    )
    return row


class TestEnrichmentSurvivesMerge:
    def test_unenriched_rerun_does_not_blank_stored_titles(self, curated_tmp):
        """--no-enrich-bills produces null titles; keep='last' would otherwise wipe
        titles an earlier enriched run had already stored."""
        pd.DataFrame([_bill(119, "HR1", title="Big Bill", policy="Taxation")]).to_parquet(
            curated_tmp / "fed_bill.parquet", index=False
        )
        out = F.upsert("fed_bill", pd.DataFrame([_bill(119, "HR1", title=None, vote_count=47)]))
        assert len(out) == 1
        row = out.iloc[0]
        assert row["title"] == "Big Bill"      # preserved
        assert row["policy_area"] == "Taxation"
        assert row["vote_count"] == 47          # but the fresh run's own fields win

    def test_a_new_title_still_overwrites_the_stored_one(self, curated_tmp):
        pd.DataFrame([_bill(119, "HR1", title="Old")]).to_parquet(
            curated_tmp / "fed_bill.parquet", index=False
        )
        out = F.upsert("fed_bill", pd.DataFrame([_bill(119, "HR1", title="Corrected")]))
        assert out.iloc[0]["title"] == "Corrected"

    def test_preservation_does_not_leak_across_different_bills(self, curated_tmp):
        """ffill within a natural-key group must not carry HR1's title onto HR2."""
        pd.DataFrame([_bill(119, "HR1", title="First")]).to_parquet(
            curated_tmp / "fed_bill.parquet", index=False
        )
        out = F.upsert("fed_bill", pd.DataFrame([_bill(119, "HR2", title=None)]))
        by_num = dict(zip(out["bill_number"], out["title"]))
        assert by_num["HR1"] == "First"
        assert by_num["HR2"] is None or pd.isna(by_num["HR2"])

    def test_preserved_columns_are_all_real_columns(self):
        for name, cols in F.PRESERVE_ON_NULL.items():
            assert set(cols) <= set(F.TABLE_COLS[name]), name

    def test_natural_key_is_never_preserved_on_null(self):
        """Preserving a key column would merge distinct rows together."""
        for name, cols in F.PRESERVE_ON_NULL.items():
            assert not (set(cols) & set(F.NATURAL_KEYS[name])), name


class TestSchemaInvariants:
    def test_every_table_has_a_natural_key_and_columns(self):
        assert set(F.NATURAL_KEYS) == set(F.TABLE_COLS)

    def test_natural_keys_are_real_columns(self):
        for name, key in F.NATURAL_KEYS.items():
            assert set(key) <= set(F.TABLE_COLS[name]), name

    def test_natural_keys_are_external_never_surrogates(self):
        """Merging on a surrogate would break the moment the id scheme changed."""
        for name, key in F.NATURAL_KEYS.items():
            for col in key:
                assert not col.startswith("fed_") or col in ("fed_person_id",) or not col.endswith("_id") or col == "icpsr_id", (name, col)

    def test_sort_order_columns_exist(self):
        for name in F.TABLE_COLS:
            df = pd.DataFrame(columns=F.TABLE_COLS[name])
            F.sort_curated(name, df)  # must not raise
