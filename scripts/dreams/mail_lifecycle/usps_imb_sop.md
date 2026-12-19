# Crowdsourced Civic USPS Intelligent Mail Barcode (IMb) Seed-Mail Network SOP

> **Current Track Status: `$0` Software-Only Turnkey Package.**
> No physical postage, envelopes, or live mailings are authorized in Wave 1. This Standard
> Operating Procedure (SOP) and companion offline ingestor (`imb_iv_mtr_ingest.py`) are 100%
> turnkey whenever a 501(c)(3) civic or academic mailing sponsor approves Stage 0 (`$10` smoke
> test).

---

## 1. Purpose and Measurement Scope

Administrative election files (such as North Carolina and Washoe County NV mail logs) record
`ballot_send_dt -> ballot_rtn_dt`, which bundles **voter kitchen-table holding time** with
two-way postal transit. Official USPS Service Performance Measurement (SPM) scores report weekly
aggregate percentages but do not expose individual corridor tail latencies across S&DC/MPFR
realignments.

This network measures real-world, zero-PII **origin-to-destination USPS First-Class automation
transit times** across up to 200 vulnerable corridors (S&DC consolidations, MPFR/LPC transitions,
PRC suspended post offices, rural/tribal routes, and metro controls) using USPS's free Informed
Visibility Mail Tracking and Reporting (`IV-MTR`) feed.

**Mandatory Methodological Caveat:** Civic seed letters travel as standard stamped First-Class
Mail (`STID 310` or `STID 050 + FIM A`) without the Official Election Mail Logo (`Tag 191`).
Consequently, seed transit times measure the **First-Class automation transit floor**
(conservative relative to Election Mail priority handling on USPS processing floors).

---

## 2. Zero-Cost USPS Account Setup (`$0` USPS Fees)

A designated 501(c)(3) civic or university research sponsor completes four free steps on USPS
Business Customer Gateway (`https://gateway.usps.com/`):

1. **Create Business Customer Gateway Account (`$0`):** Register organization identity and
   designated administrator.
2. **Obtain Customer Registration ID (`CRID`, `$0`):** Link the sponsor's physical mailing
   address to receive a unique CRID.
3. **Request 9-Digit Mailer ID (`MID`, `$0`):** Via PostalPro Mailer ID service
   (`https://postalpro.usps.com/mailing/mailer-id`), request a **9-digit MID** (`900000000`
   through `999999999`) suitable for low-volume mailers (`< 100,000` pieces/year).
4. **Configure `IV-MTR` Data Distribution Profile (`$0`):** Via PostalPro Informed Visibility
   (`https://postalpro.usps.com/InformedVisibility`), enable an `IV-MTR` Basic/Nonautomation
   Data Distribution Profile bound to the sponsor's 9-digit MID, delivering daily CSV or JSON
   piece-scan extracts via SFTP or HTTPS pull.

---

## 3. Exact USPS-Compliant IMb Encoding Specification (USPS-B-3200 & STID Appendix A)

Every seed letter carries a 65-bar Intelligent Mail barcode (`IMb`) encoding a strictly validated
**20-digit Tracking Code** plus a **5-, 9-, or 11-digit Routing Code** (up to 31 digits total):

| Field | Length | Required Value / Constraint | Compliance Rationale |
|---|---:|---|---|
| **Barcode ID** | 2 digits | `00` (no Optional Endorsement Line; 2nd digit MUST be `0`-`4`) | Standard single-piece First-Class letter per USPS-B-3200. |
| **Service Type ID (`STID`)** | 3 digits | **`310`** (Basic/Nonautomation First-Class Mail w/ `IV-MTR`, no ACS) **OR** **`050` + `FIM A`** (Basic/Nonautomation Courtesy Reply Mail by ZIP w/ Origin `IV-MTR`) | Enables automated `AFCS` + `DBCS` `IV-MTR` scans on stamped single-piece mail with zero commercial `eDoc` submission. |
| **Mailer ID (`MID`)** | 9 digits | Assigned 9-digit MID (`9XXXXXXXX`) | Free tier for low-volume civic sponsors. |
| **Serial Number** | **6 digits** | Strictly `000000` through `999999` (`9 + 6 = 15` digits total!) | **HARD USPS CAP:** `len(MID) + len(Serial)` MUST equal **15 digits**. A 9-digit serial with a 9-digit MID is 18 digits and is invalid! Enforce a 45-day non-reuse window across waves. |
| **Routing Code** | 5, 9, or 11 digits | Destination `ZIP5` (minimum) or `ZIP5 + ZIP4 + Delivery Point` | Enables destination `DBCS` automated sorting scans. |

### Explicitly Forbidden STIDs and Markings (Hard-Rejected by `imb_iv_mtr_ingest.py`)

- **NEVER use `STID 300`:** Basic First-Class without `IV-MTR` generates **0% scan capture**.
- **NEVER use `STID 270` or `271`:** Full-Service STIDs require commercial PostalOne! `eDoc`
  manifests and BMEU induction; stamped blue-box letters fail Full-Service ingestion.
- **NEVER use `STID 777`, `778`, or Official Election Mail Logo (`Tag 191`):** Restricted under
  DMM Section 703.8 strictly to authorized federal, state, and local election officials.

---

## 4. Postage, Blue-Box Induction, and MDA Pre-Print Review Checklist

### Postage & Induction (`$0.82` Forever Stamps -- July 12, 2026 USPS Rate)

- Affix a retail **`$0.82` USPS Forever stamp** (1-oz First-Class letter rate effective
  July 12, 2026) to every seed letter instead of leasing a commercial postage meter.
- Induct letters exclusively via **USPS blue collection boxes** (or retail post office lobby
  drops) so mailpieces consistently pass through origin **Advanced Facer Canceler System
  (`AFCS`)** equipment for origin timestamping before **Delivery Barcode Sorter (`DBCS`)**
  destination scans.

### Pre-Print Mailpiece Design Analyst (MDA) / ABRM Review Checklist

Before printing Stage 0 or Stage 1 envelopes, submit a sample mailpiece PDF to a USPS Mailpiece
Design Analyst (`MDA`) or Automated Business Reply Mail (`ABRM`) tool and verify all 8 items:

- [ ] **Envelope Dimensions:** Standard #10 (`4.125" x 9.5"`) or #9 (`3.875" x 8.875"`) machinable
      letter, aspect ratio between `1.3` and `2.5`, thickness `0.009"` to `0.25"`, weight `<= 1.0 oz`.
- [ ] **Barcode Clear Zone:** IMb placed either in the address block or lower-right barcode clear
      zone (`4.75"` from right edge, `0.625"` from bottom edge) with `>= 0.125"` horizontal and
      `>= 0.028"` vertical quiet zones.
- [ ] **Print Contrast & Pitch:** Minimum 30% print reflectance difference (black ink on white
      envelope), pitch `20-24` bars per inch, full-bar height `0.125"-0.165"`.
- [ ] **FIM Placement (`STID 050` only):** If using `STID 050` Courtesy Reply Mail, print
      **`FIM A`** (`0.125"` from top edge, `1.75"-3.0"` from right edge) aligned with the stamp
      zone; omit FIM for standard `STID 310` outgoing letters.
- [ ] **STID Verification:** Confirm barcode decodes cleanly to `STID 310` or `STID 050` (NOT
      `300`, `270`, `271`, `777`, or `778`) using PostalPro's IMb Encoder/Decoder.
- [ ] **15-Digit MID + Serial Check:** Confirm exact 9-digit MID + 6-digit serial (`15` digits).
- [ ] **Non-Election Branding:** Confirm return address identifies the 501(c)(3) research sponsor
      and carries zero election-official insignia or `Tag 191`.
- [ ] **MDA Written Sign-Off:** Archive MDA approval receipt alongside the Stage 0 test manifest.

---

## 5. Zero-PII Volunteer Topology and Single-Grain ODCS v3.2.0 Contracts

1. **Private Local Roster (`chmod 600` ONLY, NEVER published):** Maps synthetic 6-digit
   `piece_serial_id` + `wave_id` solely to `(origin_zip3, dest_zip3, drop_type, induction_ts_utc)`.
   Volunteer names, street addresses, emails, and phone numbers are NEVER stored in the roster
   consumed by `imb_iv_mtr_ingest.py` and NEVER enter scan telemetry.
2. **Cryptographic Piece Key (`piece_serial_hmac`):** Ingestor hashes
   `v1|IMB|{mailer_id}|{wave_id}|{serial_number}` via keyed HMAC-SHA256 (`>= 32`-byte external
   pepper) so raw MID+serial strings are not exposed publicly while preserving piece-leg joins.
3. **Two Strictly Single-Grain ODCS `v3.2.0` Output Tables:**
   - **`imb_seed_scan_legs.parquet`** (`entity_grain="public_facility"`): One row per tracked
     seed piece (`piece_serial_hmac`, `wave_id`, `stid`, `origin_zip3`, `dest_zip3`, `drop_type`,
     `induction_ts_utc`, `first_afcs_ts`, `origin_plant_facility_id`, `dest_dbcs_ts`,
     `dest_plant_facility_id`, `operation_code`, `elapsed_business_days`, `afcs_captured_flag`,
     `dbcs_captured_flag`, `complete_leg_flag`, `crosses_sdc_flag`, `crosses_mpfr_flag`).
   - **`imb_seed_corridor_summary.parquet`** (`entity_grain="voter_aggregate"`): Corridor-by-wave
     aggregates (`k >= 11` suppression per `(wave_id, origin_zip3, dest_zip3)` with primary +
     complementary suppression) reporting piece counts, capture rates, median/p90 elapsed business
     days, and S&DC/MPFR exposure flags.

---

## 6. Three-Stage Gated Budget and Quantitative `KILL` Gates

Unit cost basis: `$0.82` retail Forever stamp + `$0.15` envelope/print supplies = **`$0.97` / piece**
(`$0` USPS CRID/MID/`IV-MTR` fees, `$0` cloud ingest via R2 + GitHub Actions).

| Stage | Scope | Pieces | Total Cost | Mandatory `KILL` / Go Gate |
|---|---|---:|---:|---|
| **Current Track** | Software, SOP, validator, offline ingestor & tests | `0` | **`$0`** | Unit tests + ODCS parity + PII guards green |
| **Stage 0 Smoke** | 10 self-addressed letters across 5 USPS processing plants | `10` | `$10` | **KILL / redesign with MDA** if `< 9/10` (`< 90%`) capture BOTH `AFCS` origin and `DBCS` destination scans in `IV-MTR` without `eDoc` |
| **Stage 1 Pilot** | 50 priority corridors x 4 waves | `200` | `$194` | **Block Stage 2** if `< 85%` of pilot pieces register complete origin-to-destination `IV-MTR` scan legs |
| **Stage 2 Full 2028** | 200 corridors x 8 waves (`T-42` to `T-0`) | `1,600` | `$1,552` | Publish weekly corridor transit dashboards alongside USPS SPM `zcta3` |

---

## 7. Turnkey Offline Ingestion Command

Once `IV-MTR` CSV or JSON files arrive from USPS Business Customer Gateway:

```bash
PYTHONPATH=. .venv/bin/python scripts/dreams/mail_lifecycle/imb_iv_mtr_ingest.py \
  --iv-mtr-input /path/to/iv_mtr_scans.csv \
  --roster-csv /path/to/chmod600_seed_roster.csv \
  --modernization-parquet /path/to/usps_modernization_facilities_2026.parquet \
  --out-dir /path/to/output_dir \
  --stage stage0_smoke
```
