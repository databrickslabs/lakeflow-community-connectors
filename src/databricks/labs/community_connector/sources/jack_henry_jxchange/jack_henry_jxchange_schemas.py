"""Static schemas and metadata for the Jack Henry jXchange connector."""

from pyspark.sql.types import (
    ArrayType,
    DateType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

_MONEY = DecimalType(38, 6)


def _s(name: str) -> StructField:
    return StructField(name, StringType(), True)


GL_ACCOUNTS_SCHEMA = StructType(
    [
        _s("AcctId"),
        _s("AcctTitle"),
        _s("AcctType"),
        StructField("CurBal", _MONEY, True),
        _s("BrCode"),
        _s("BrDesc"),
        _s("GLCostCtr"),
        _s("GLCostCtrDesc"),
        _s("GLProdCode"),
        _s("GLProdDesc"),
        _s("GLInqType"),
        _s("GLCnsldtAcctId"),
        StructField("GLTotalLvl", LongType(), True),
    ]
)

GL_ACCOUNT_HISTORY_SCHEMA = StructType(
    [
        _s("AcctId"),
        _s("AcctTitle"),
        _s("AcctType"),
        _s("AffCode"),
        StructField("Amt", _MONEY, True),
        StructField("BatchNum", LongType(), True),
        _s("BrCode"),
        _s("BrDesc"),
        StructField("EffDt", DateType(), True),
        _s("EFTTrnId"),
        _s("GLCostCtr"),
        _s("GLCostCtrDesc"),
        _s("GLInterfaceCode"),
        _s("GLProdCode"),
        _s("GLProdDesc"),
        _s("GroupCode"),
        _s("GroupDesc"),
        StructField("ImgNum", LongType(), True),
        _s("MemoPost"),
        _s("OffCode"),
        _s("OffDesc"),
        StructField("PostDt", DateType(), True),
        _s("RefDescCode"),
        StructField("SeqNum", LongType(), True),
        _s("SrcCodeDesc"),
        _s("TrnApprvUsrId"),
        _s("TrnCodeCode"),
        _s("TrnCodeDesc"),
        _s("TrnEntryTime"),
        _s("TrnType"),
        _s("TrnUsrId"),
        _s("TrnRcptId"),
        StructField("TrnDescArray", ArrayType(StructType([_s("Rmk")])), True),
    ]
)

ACCOUNT_KEY = ["AcctId", "BrCode", "GLCostCtr", "GLProdCode"]

TABLE_SCHEMAS = {
    "gl_accounts": GL_ACCOUNTS_SCHEMA,
    "gl_account_history": GL_ACCOUNT_HISTORY_SCHEMA,
}

TABLE_METADATA = {
    "gl_accounts": {
        "primary_keys": ACCOUNT_KEY,
        "ingestion_type": "snapshot",
    },
    "gl_account_history": {
        "primary_keys": ACCOUNT_KEY + ["BatchNum", "SeqNum", "PostDt"],
        "cursor_field": "PostDt",
        "ingestion_type": "cdc",
    },
}

SOAP_NS = "http://jackhenry.com/jxchange/TPG/2008"
SOAP_ACTION_PREFIX = "http://jackhenry.com/ws/"
DEFAULT_SCOPE = "https://jackhenry.com/jx/service-gateway.write"
