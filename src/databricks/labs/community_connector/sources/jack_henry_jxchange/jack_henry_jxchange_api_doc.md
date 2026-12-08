# **Jack Henry jXchange API Documentation**

Scope of this document: two tables, `gl_accounts` and `gl_account_history`. jXchange is a **SOAP/XML** API (not REST/JSON). Every call is an HTTP POST of a SOAP envelope. All field names below are taken from the official jackhenry.dev reference.

## **Authorization**

Preferred method: **OAuth 2.0 client-credentials with a signed JWT** (the "SOAP Authentication Update"). The legacy WS-Security (username/password or SAML assertion in `wsse:Security`) is being retired and is listed here only as an alternative.

- Timeline (official): new gateway + OAuth available since 2025-04-30; OAuth mandatory for new customer implementations from 2026-04-30; username/password model terminated 2028-04-30.
- Setup: the consumer creates a public/private key pair and gives the institution (FI) the public key (PEM) or a JWKS URL. The FI creates the API client and returns a `client_id`.
- Token request: OAuth 2.0 client-credentials flow with a signed JWT client assertion. Required scope: `https://jackhenry.com/jx/service-gateway.write`.
- New endpoint host: `jx.jackhenry.com`. Jack Henry egress IPs: `216.116.94.0/24`.
- Username/password must NOT be included in SOAP security headers when using OAuth.
- Connector stores: `client_id`, the private key (PEM), the token URL, `InstRtId` (9-digit routing/transit number identifying the institution) and `InstEnv`. It exchanges for an access token at runtime; it does not run any user-facing flow.
- TBD: exact token endpoint URL, JWT claim set (`aud`, `iss`, `sub`), and the full SOAP URL path on `jx.jackhenry.com` are not in the public pages fetched (Postman workspace / Digital Toolkit pages referenced by Jack Henry hold them). Confirm with Jack Henry developer relations.
- TBD: how the access token is presented on the SOAP call (assumed `Authorization: Bearer <token>` HTTP header); not stated verbatim on the public page.

Example request skeleton (headers; body is in the Read section):

```
POST https://jx.jackhenry.com/<TBD-soap-path>
Content-Type: text/xml; charset=utf-8
SOAPAction: "http://jackhenry.com/ws/GLAcctSrch"
Authorization: Bearer <access_token>      # assumed, see TBD
```

Every request body must carry a `jXchangeHdr` with at least `InstRtId` (required in all requests), plus `InstEnv` (`PROD`/`TEST`), `jXLogTrackingId`, `ValidConsmName`, `ValidConsmProd` (see the official sample).

## **Object List**

Static list (the two objects in scope). Each maps onto a jXchange service in the `TPG_InquiryMaster.xsd` container, namespace `http://jackhenry.com/jxchange/TPG/2008`, group "Inquiry".

| Table | Service(s) used | SoapAction |
|---|---|---|
| `gl_accounts` | `GLAcctSrch` (list, returns summary rows); `GLAcctInq` (get one account, returns detail) | `http://jackhenry.com/ws/GLAcctSrch`, `http://jackhenry.com/ws/GLAcctInq` |
| `gl_account_history` | `GLHistSrch` (GL history / memo-post transactions) | `http://jackhenry.com/ws/GLHistSrch` |

Notes:
- There is no service named `GLAcctHistInq`. GL transaction history is `GLHistSrch`. (`GLAcctInq` also returns monthly/quarterly amounts, but that is account-level aggregates, not transactions.)
- No API call lists object names; the list is static.
- Hierarchy: `gl_account_history` rows are keyed under a GL account (`AcctId` + `BrCode` + `GLCostCtr` + `GLProdCode`), so history is read per account taken from `gl_accounts`.

## **Object Schema**

There is no schema-discovery API for these services (XSDs/WSDL are published in the Jack Henry developer portal; the field lists below come from the reference pages). Static schemas:

### gl_accounts — from `GLAcctSrch` response, element `GLAcctSrchRecArray/GLAcctSrchRec`

| Field | Description / notes |
|---|---|
| AcctId | GL account identifier (string) |
| AcctTitle | Account title (**deprecated** per XSD contract tenets, effective 2017-01-01; example responses still populate it) |
| AcctType | Account type code (e.g. `A`) |
| CurBal | Current balance (decimal) |
| BrCode | Branch code |
| BrDesc | Branch description |
| GLCostCtr | GL cost center |
| GLCostCtrDesc | Cost center description |
| GLProdCode | GL product code |
| GLProdDesc | GL product description |
| GLInqType | `Cnsldt` / `Cur` / `PriorEOM` (default `Cur`) |
| GLCnsldtAcctId | Consolidated account id |
| GLTotalLvl | Totaling level assigned to GL accounts |

Optional detail enrichment — `GLAcctInq` response (`GLAcctInqRec`), fetched per account key:

- `GLAcctInqRec` simple elements: AcctStatDesc, AcctTypeDesc, AvgYTDBal, BalYTDAmt, BegLastYrBal, BegPrevYrBal, BegYrBal, BrDesc, CallRpt1Desc..CallRpt4Desc, CurBal, DlyBalChngAmt, GLProdDesc, OffDesc, YestBal.
- `GLAcctInfoRec` simple elements: AcctStat, AcctTitle (deprecated), AcctType, BrCode, CallRpt1Code..CallRpt4Code, CapitalRiskPct, DescReqType, ExclCnsldtType, GLCnsldtAcctId, GLCostCtr, GLPostFreqUnits (`Dly`/`Month`), GLProdCode, GLSubjAcctRecon, GLTotalLvl, LastActDt, LastMainDt, OffCode, OffReqType, OpenDt, PODPostAllwType, PrtDlyRpt, PrtSumRpt, StdBalType (`Cr`/`Dr`), StdTrnType (`Both`/`Cr`/`Dr`).
- Nested arrays in `GLAcctInfoRec`:
  - `GLCombStmtInfoArray/GLCombStmtInfoRec`: GLCombStmtCode, GLCombStmtDesc, GLCombStmtText
  - `GLMonthAmtInfoArray/GLMonthAmtInfoRec`: CalMonth (Jan, Feb, Mar, Apr, May, June, July, Aug, Sep, Oct, Nov, Dec), CalYr, MonthActAmt, MonthAvgBalAmt, MonthBalAmt, MonthBdgAmt, OrigBdgAmt, WorkBdgAmt
  - `GLQtrAmtInfoArray/GLQtrAmtInfoRec`: QtrAvgBalAmt, QtrBalAmt, QtrBegDt, QtrEndDt
  - `UserDefInfoArray/UserDefInfo`: UserDefCode, UserDefDesc, UserDefDt, UserDefInfo1, UserDefInfo2, UserDefInfo3, UserDefTxt
- Response also echoes AcctId, BrCode, GLCostCtr, GLProdCode, GLInqType, GLCnsldtAcctId.

Example `GLAcctSrchRec` (official sample):

```xml
<GLAcctSrchRec>
  <AcctId>1090</AcctId><AcctTitle>FEDERAL RESERVE BANK</AcctTitle><AcctType>A</AcctType>
  <CurBal>3671993062.67</CurBal><BrCode>1</BrCode><BrDesc>Monett Office</BrDesc>
  <GLCostCtr>0</GLCostCtr><GLProdCode>0</GLProdCode><GLProdDesc>DEFAULT PRODUCT CODE</GLProdDesc>
  <GLInqType>Cur</GLInqType><GLCnsldtAcctId>0</GLCnsldtAcctId><GLCostCtrDesc>DEFAULT COST CENTER</GLCostCtrDesc>
</GLAcctSrchRec>
```

### gl_account_history — from `GLHistSrch` response, element `GLHistSrchRecArray/GLHistSrchRec`

| Field | Description |
|---|---|
| AcctId | GL account id |
| AcctTitle | Account title (deprecated 2017-01-01) |
| AcctType | Account type code |
| AffCode | Code for how the behavior influenced account values (e.g. `B`) |
| Amt | Transaction amount (decimal) |
| BatchNum | Batch number (integer) |
| BrCode / BrDesc | Branch code / description |
| EffDt | Effective date (date, `YYYY-MM-DD`) |
| EFTTrnId | EFT document reference |
| GLCostCtr / GLCostCtrDesc | Cost center / description |
| GLInterfaceCode | GL interface code |
| GLProdCode / GLProdDesc | Product code / description |
| GroupCode / GroupDesc | Grouping code / description |
| ImgNum | Image key of the transaction |
| MemoPost | Memo-posted indicator (e.g. `N`) |
| OffCode / OffDesc | Officer code / short name |
| PostDt | Posting date (date) |
| RefDescCode | Standard description code |
| SeqNum | Transaction sequence number (integer) |
| SrcCodeDesc | Source (original entry) description |
| TrnApprvUsrId | Approving user id |
| TrnCodeCode / TrnCodeDesc | Transaction code / description |
| TrnEntryTime | Time the transaction was accepted |
| TrnType | Transaction type (e.g. `D`, `C`) |
| TrnUsrId | Initiating user id |
| TrnRcptId | Receipt id (present in the official sample response; not in the element list on the reference page) |
| TrnDescArray/RmkInfo/Rmk | Array of free-text remarks (child rows or JSON array) |
| x_ACHHistSrchRec/ACHHistSrchRec | Optional ACH extension, only returned if requested via `IncXtendElemArray`: ACHAddeType, ACHBatchNum, ACHCompDiscrData, ACHCompDtDesc, ACHCompEntryDesc, ACHCompId, ACHCompName, ACHDtSttl, ACHEffDt, ACHFileRefId, ACHIndvDiscrData, ACHIndvId, ACHIndvName, ACHRetRsnCode, ACHRetRsnDesc, ACHSeqNum, ACHStdEntryClass, ACHSvcClass, ACHTraceId, ACHTraceNum (deprecated 2018-01-01), ACHTrnCode, ACHTrnDesc |

The response header (`SrchMsgRsHdr`) holds `SentRec`, `MoreRec`, `Cursor`, `TotRec`, and `MsgRecInfoArray` (error/warning messages: ErrCat, ErrCode, ErrDesc, ErrElem, ErrElemVal).

## **Get Object Primary Keys**

Static; no API.

- `gl_accounts`: composite key **(AcctId, BrCode, GLCostCtr, GLProdCode)**. The official docs say BrCode, GLCostCtr and GLProdCode "are part of the key for the General Ledger account identification" as required by the service provider. The sample shows the same AcctId 1090 repeated with different cost-center/product combinations, which confirms AcctId alone is not unique.
- `gl_account_history`: the docs define no transaction id, so the connector uses the composite key **(AcctId, BrCode, GLCostCtr, GLProdCode, BatchNum, SeqNum, PostDt)**. `SeqNum` is the integer assigned to a specific transaction and `BatchNum` groups transactions. When the FI has not mapped batch numbers, SilverLake puts all GL transactions in batch 907 (official FAQ), so `SeqNum` supplies the uniqueness there. In the official sample, entries in batch 907 have distinct `SeqNum` values (99, 98). The connector deduplicates on this key and does not depend on `TrnRcptId`.

## **Object's ingestion type**

- `gl_accounts`: `snapshot`. `GLAcctSrch` has no modified-since filter; `LastMainDt`/`LastActDt` exist only in `GLAcctInq` detail (per-account call), not as a search filter. No deletion feed.
- `gl_account_history`: `append` semantics, implemented as `cdc` keyed on the composite key so the lookback re-read deduplicates. `GLHistSrch` filters by `StartDt`/`EndDt` against `PostDt` (default) or `EffDt`; transactions are immutable postings, but there is no change feed, and no delete feed. Treat as append with a lookback window (see below).

## **Read API for Data Retrieval**

All calls: HTTP `POST`, `Content-Type: text/xml`, SOAP 1.1 envelope, body element in namespace `http://jackhenry.com/jxchange/TPG/2008`, `SOAPAction` header per the table above.

### Pagination (search services, both tables)

The search request header `SrchMsgRqHdr` contains `jXchangeHdr`, `MaxRec` (max records to return) and `Cursor` (state from the previous response). The response header `SrchMsgRsHdr` returns `SentRec`, `MoreRec` (`true`/`false`), `Cursor`, `TotRec`. Loop: send with empty `Cursor`; while `MoreRec = true`, resend the same request with `Cursor` from the response. Official sample: `MaxRec=10`, response `SentRec=10, MoreRec=true, Cursor=11, TotRec=12`. TBD: the maximum allowed `MaxRec` and whether the cursor expires; not documented publicly (provider-dependent).

### gl_accounts — `GLAcctSrch`

Request elements (at least one filter is required — "documented choice" — the root elements are optional but one must be supplied): `AcctId`, `AcctTitle`, `BrCode`, `GLCostCtr`, `GLProdCode`. `AcctId` has attribute `SrchType` = `Exact` | `StartsWith` | `EndsWith`; `AcctTitle` `SrchType` = `Exact` | `StartsWith` | `Contains`. 

Enumerating all accounts: because a filter is required, use a `AcctId` with `SrchType="StartsWith"` and a prefix, iterating prefixes (e.g. `0`..`9`), or iterate `BrCode`. TBD: whether an empty/wildcard filter is accepted by a given provider (SilverLake, CIF 20/20, etc.) is not documented; verify live.

```xml
<SOAP-ENV:Envelope xmlns:SOAP-ENV="http://schemas.xmlsoap.org/soap/envelope/">
  <SOAP-ENV:Body>
    <GLAcctSrch xmlns="http://jackhenry.com/jxchange/TPG/2008">
      <SrchMsgRqHdr>
        <jXchangeHdr>
          <jXLogTrackingId>{uuid}</jXLogTrackingId>
          <InstRtId>011001276</InstRtId><InstEnv>TEST</InstEnv>
          <ValidConsmName>{name}</ValidConsmName><ValidConsmProd>{prod}</ValidConsmProd>
        </jXchangeHdr>
        <MaxRec>10</MaxRec><Cursor/>
      </SrchMsgRqHdr>
      <AcctId SrchType="StartsWith">1</AcctId>
    </GLAcctSrch>
  </SOAP-ENV:Body>
</SOAP-ENV:Envelope>
```

Optional enrichment: for each (AcctId, BrCode, GLCostCtr, GLProdCode), call `GLAcctInq` (`MsgRqHdr` + `AcctId` required; `BrCode`, `GLCostCtr`, `GLProdCode` as required by the provider; optional `GLInqType` = `Cur`|`Cnsldt`|`PriorEOM`, `GLCnsldtAcctId`). This is a non-paginated single-record call (N+1 pattern); use only if the detail fields are needed.

### gl_account_history — `GLHistSrch`

Request elements: `AcctId`, `BatchNum` (choice at root: at least one of them is required), optional `BrCode`, `GLCostCtr`, `GLProdCode`; filters `StartDt`, `EndDt` (inclusive; compared with `PostDt` by default, or `EffDt` when `SrtMthd=EffDt`), `LowAmt`, `HighAmt` (compared with `Amt`), `MemoPostInc` (`Excl` default | `Only` | `True`), `SrtMthd` (`Amt` | `EffDt` | `PostDt`; `ChkNum` is NOT supported for GL history), and `IncXtendElemArray/IncXtendElemInfo/XtendElem` to ask for `x_` extension elements (e.g. `x_ACHHistSrchRec`). Plus `SrchMsgRqHdr` with `MaxRec`/`Cursor`.

Date semantics: only `StartDt` → records on/after; only `EndDt` → on/before; both → inclusive range. Results are returned last-in-first-out (newest first). Consumers that send the full composite key in `AcctId` should be parsed by the provider into BrCode/GLCostCtr/GLProdCode.

SilverLake quirk (official FAQ): `BatchNum` may be required, but if the FI has not mapped batch numbers the provider uses **batch 907** for all GL transactions.

```xml
<GLHistSrch xmlns="http://jackhenry.com/jxchange/TPG/2008">
  <SrchMsgRqHdr>
    <jXchangeHdr>...</jXchangeHdr>
    <MaxRec>100</MaxRec><Cursor/>
  </SrchMsgRqHdr>
  <AcctId>1090</AcctId>
  <BrCode>1</BrCode><GLCostCtr>100</GLCostCtr><GLProdCode>450</GLProdCode>
  <StartDt>2020-12-01</StartDt><EndDt>2020-12-31</EndDt>
  <MemoPostInc>Excl</MemoPostInc><SrtMthd>PostDt</SrtMthd>
</GLHistSrch>
```

Example response record: see the field table above (AcctId 1090, PostDt 2020-12-29, Amt .02, BatchNum 907, SeqNum 99, TrnType D, MemoPost N, with `TrnDescArray/RmkInfo/Rmk` remarks).

### Incremental strategy

- `gl_account_history`: cursor = `PostDt`. Request `StartDt = last_cursor - lookback` (suggest a few days to cover late/backdated posts and `EffDt` differences) and `EndDt` = today, per account; dedupe on the composite key. Since results are newest-first, page through the whole range before advancing the cursor. Because history is per account, iterate the account keys from `gl_accounts`. Memo-posted items: default `Excl`; set `MemoPostInc=True` to also capture them (later turn into real postings — hence the lookback).
- Deletes: none exposed; not supported.
- `gl_accounts`: full refresh each run.

### Rate limits

TBD: no public rate limits found. Recommend sequential requests with modest `MaxRec` and backoff on SOAP faults; the fault/error structure is in `MsgRecInfoArray` (ErrCat/ErrCode/ErrDesc) in the response header.

## **Field Type Mapping**

| jXchange type | Spark type |
|---|---|
| string / code elements (AcctId, AcctType, BrCode, GLCostCtr, GLProdCode, TrnType, AffCode, ...) | StringType |
| monetary decimals (CurBal, Amt, MonthBalAmt, YestBal, ...) | DecimalType (or StringType→Decimal; precision TBD; sample shows `.02`, `3671993062.67`, negative values) |
| integer counters (BatchNum, SeqNum, ImgNum, CalYr, GLTotalLvl) | LongType |
| date (`YYYY-MM-DD`: PostDt, EffDt, OpenDt, LastActDt, QtrBegDt) | DateType |
| time (TrnEntryTime) | StringType (format TBD) |
| boolean-like (`true`/`false`: OffReqType, DescReqType, PrtDlyRpt, ...) | BooleanType |
| `MemoPost` / `ACHAddeType` | String (`N`) / Boolean |
| arrays (TrnDescArray, GLMonthAmtInfoArray, ...) | ArrayType(StructType) |

Behaviors: elements the provider doesn't support are simply absent; amounts may be zero rather than missing per the contract; some elements are deprecated (AcctTitle, AuthenUsrId, ACHTraceNum) but still returned by providers; XML elements `Ver_n` and `Custom` are version placeholders and should be ignored.

## Sources and References

| Source | URL | Confidence |
|---|---|---|
| Official: GL Account Search | https://jackhenry.dev/jxchange-soap/api-reference/core-services/glacctsrch/ | Highest |
| Official: GLAcctSrch developer resources (sample XML) | https://jackhenry.dev/jxchange-soap/api-reference/core-services/glacctsrch/glacctsrch/ | Highest |
| Official: GL Account Inquiry | https://jackhenry.dev/open-enterprise-api-docs/enterprise-soap-api/api-reference/core-services/glacctinq/ | Highest |
| Official: GLAcctInq developer resources | https://jackhenry.dev/jxchange-soap/api-reference/core-services/glacctinq/glacctinq/ | Highest |
| Official: GL History Search | https://jackhenry.dev/jxchange-soap/api-reference/core-services/glhistsrch/ | Highest |
| Official: GLHistSrch developer resources (sample XML, FAQ) | https://jackhenry.dev/jxchange-soap/api-reference/core-services/glhistsrch/glhistsrch/ | Highest |
| Official: SOAP Authentication Update (OAuth 2.0) | https://jackhenry.dev/open-enterprise-api-docs/oauth-info/ | Highest |

Accessed 2026-12-08 (UTC). A web-search summary was used only to locate pages and was cross-checked against the pages above; where it disagreed (it suggested a `GLAcctHistInq` service), the official reference won (no such service). No open-source jXchange connector was found, so no second independent implementation was available, so schema claims rest on the official pages only (each field list was taken directly from them). Gaps are marked `TBD:` above.
