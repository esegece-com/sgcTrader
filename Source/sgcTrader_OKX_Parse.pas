{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_OKX_Parse;

{$I sgcVer.inc}
{ OKX v5 parse layer: pure functions (no I/O, no broker state) that turn the
  REST and WebSocket payloads of OKX v5 into the unified records of
  sgcTrader_Types. The OKX counterpart of sgcTrader_BinanceFutures_Parse.
  Venue reference: https://www.okx.com/docs-v5/en/ (read on 2026-11-26),
  sections Public Data, Order Book Trading (Market Data, Trade), Trading
  Account, WebSocket (Login, Subscribe, Order book channel and its Sequence
  ID and Checksum notes) and Error Codes.

  Markets: instType SPOT and SWAP with ctType linear settled in USDT or USDC
  (unified "BTC/USDT", "BTC/USDT:USDT", "BTC/USDC:USDC"). Inverse swaps,
  FUTURES, OPTION and MARGIN entries are skipped and counted, never mapped.

  Contract rule (SWAP). OKX sizes (sz, minSz, lotSz, accFillSz, fillSz, pos,
  book and trade sizes) are contracts; one contract is ctVal (x ctMult, 1
  for linear swaps) units of the base asset (ctValCcy). The unified records
  hold base units: base = contracts x ctVal and contracts = base / ctVal,
  both computed exactly (no float, False when the exact result needs more
  than 18 decimals). The registry instrument stores ContractSize = ctVal,
  LotStep = lotSz x ctVal and MinQty = minSz x ctVal, so a base quantity on
  the LotStep grid is always a whole number of lotSz contracts and the book
  lots (QtyLots) are the same number on both grids. SPOT has ContractSize 1.

  Fee sign rule. OKX fee, fillFee and the trade-fee rates are negative when
  charged and positive for a rebate; the unified TsgcTraderFill.Fee and the
  instrument fee rates are the cost (positive when charged), so the sign is
  flipped.

  Book sequence rule (Order book channel, Sequence ID). A snapshot has
  prevSeqId = -1. An update is in sequence when its prevSeqId equals the
  seqId of the previous message, else it is a gap (resubscribe). seqId =
  prevSeqId with empty asks and bids is the keep alive sent after about 60 s
  without changes. seqId < prevSeqId is a sequence reset after maintenance;
  the bspOKX policy of sgcTrader_OrderBook resyncs on it.

  Checksum. The books checksum is the CRC32 (signed 32 bit) of the first 25
  bids and asks as "bid1Px:bid1Sz:ask1Px:ask1Sz:bid2Px:...", a side with
  fewer levels simply ends early. The current doc page only says
  "the first 25 bids and asks joined with colons"; the interleaved order is
  the one OKX used while the checksum was live and cannot be checked against
  the venue any more. OKX deprecated it: the field is still sent
  on books but its value is fixed to 0, so a 0 is never compared.

  Hot path functions (books, trades, tickers, candles, mark price, funding,
  route) use sgcTrader_JSONScan and return False on malformed or off grid
  input, never raise; they parse both the REST answer (code, msg, data) and
  the WebSocket push (arg, action, data), and return False when the REST
  code is not 0 (call sgcTraderOKXParseError for the details). Instruments,
  trade fee, the error envelope and the order ack (cold path, System.JSON)
  raise EsgcTraderOKX on a malformed body. The private channels (orders,
  positions, account) and the event replies use System.JSON and return
  False on malformed input. }

interface

uses
  System.SysUtils, System.Generics.Collections, System.JSON,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments,
  sgcTrader_OrderBook, sgcTrader_JSONScan, sgcTrader_Binance_Parse;

const
  CS_SGCTRADER_OKX_INSTID_MAX = 40;
  CS_SGCTRADER_OKX_CHANNEL_MAX = 32;
  CS_SGCTRADER_OKX_CLORDID_MAX = 32;
  CS_SGCTRADER_OKX_CHECKSUM_DEPTH = 25;

  { the public Lv1 fee rates (regular user), replaced by the account rates
    of trade-fee when the broker has keys }
  CS_SGCTRADER_OKX_SPOT_MAKER_FEE = '0.0008';
  CS_SGCTRADER_OKX_SPOT_TAKER_FEE = '0.001';
  CS_SGCTRADER_OKX_SWAP_MAKER_FEE = '0.0002';
  CS_SGCTRADER_OKX_SWAP_TAKER_FEE = '0.0005';

type
  EsgcTraderOKX = class(Exception);

  TsgcTraderOKXInstType = (oitUnknown, oitSpot, oitMargin, oitSwap, oitFutures,
    oitOption);

  TsgcTraderOKXMessageKind = (omkUnknown, omkPush, omkLogin, omkSubscribe,
    omkUnsubscribe, omkError, omkNotice, omkOpReply, omkPong);

  TsgcTraderOKXChannel = (ocUnknown, ocBooks, ocTrades, ocTickers, ocCandle,
    ocMarkPrice, ocFundingRate, ocOrders, ocPositions, ocAccount,
    ocBalanceAndPosition, ocOrdersAlgo);

  TsgcTraderOKXSeqCheck = (oscSnapshot, oscInSequence, oscHeartbeat,
    oscReset, oscGap);

  { route of any WebSocket text: the push (arg + data), the event replies
    (login, subscribe, unsubscribe, error, notice), the op replies (order,
    cancel-order, ...: "op" + "id") and the "pong" answer to "ping" }
  TsgcTraderOKXRoute = record
    Kind: TsgcTraderOKXMessageKind;
    Channel: TsgcTraderOKXChannel;
    { "action": "snapshot" (books) }
    IsSnapshot: Boolean;
    { "code" of replies, 0 when absent }
    Code: Int64;
    ChannelLen: Integer;
    ChannelChars: array [0 .. CS_SGCTRADER_OKX_CHANNEL_MAX - 1] of Char;
    InstIdLen: Integer;
    InstIdChars: array [0 .. CS_SGCTRADER_OKX_INSTID_MAX - 1] of Char;
    function InstIdIs(const aInstId: string): Boolean;
    function InstId: string;
    function ChannelName: string;
    { "1m" for candle1m, '' for the other channels }
    function CandleBar: string;
  end;

  { the grids of one instrument: Price on tickSz, Qty on the wire lot
    (lotSz: base units for SPOT, contracts for SWAP) }
  TsgcTraderOKXMarket = record
    InstId: string;
    Symbol: string;
    Kind: TsgcTraderMarketKind;
    PriceTick: TsgcTraderDecimal;
    { base units }
    LotStep: TsgcTraderDecimal;
    { ctVal, 1 for SPOT }
    ContractValue: TsgcTraderDecimal;
    { lotSz as OKX sends it }
    WireLotStep: TsgcTraderDecimal;
    Price: TsgcTraderJSONScanGrid;
    Qty: TsgcTraderJSONScanGrid;
    { False when the instrument has no native symbol or no valid grid }
    function Init(const aInstrument: TsgcTraderInstrument): Boolean;
  end;

  TsgcTraderOKXInstrumentInfo = record
    Instrument: TsgcTraderInstrument;
    InstType: TsgcTraderOKXInstType;
    InstIdCode: Int64;
    { fee group of trade-fee feeGroup }
    GroupId: string;
    { the wire values: tickSz, lotSz and minSz (contracts for SWAP), ctVal
      (1 for SPOT) }
    TickSz: TsgcTraderDecimal;
    LotSz: TsgcTraderDecimal;
    MinSz: TsgcTraderDecimal;
    CtVal: TsgcTraderDecimal;
    NativeState: string;
  end;

  TsgcTraderOKXSkipped = record
    Inverse: Integer;
    Futures: Integer;
    Option: Integer;
    Other: Integer;
    function Total: Integer;
  end;

  { Code: the envelope code (1 all failed, 2 partial, or the error code);
    SCode and SMsg: the first data item with a non zero sCode. Reason maps
    SCode when set, else Code. }
  TsgcTraderOKXError = record
    Code: Integer;
    Msg: string;
    SCode: Integer;
    SMsg: string;
    Reason: TsgcTraderBinanceErrorReason;
  end;

  TsgcTraderOKXOrderAck = record
    OrdId: string;
    ClOrdId: string;
    Time: Int64;
  end;

  { books snapshot or update, REST /market/books (a snapshot, no prevSeqId:
    PrevSeqId stays -1). The level arrays grow only when a message has more
    levels than their capacity; only the first BidCount and
    AskCount entries are valid. QtyLots counts LotStep (base)
    or lotSz (contracts) steps, the same number. }
  TsgcTraderOKXBook = record
    Time: Int64;
    SeqId: Int64;
    PrevSeqId: Int64;
    Checksum: Integer;
    IsSnapshot: Boolean;
    Bids: TArray<TsgcTraderBookLevel>;
    Asks: TArray<TsgcTraderBookLevel>;
    BidCount: Integer;
    AskCount: Integer;
    procedure Init(aCapacity: Integer);
    function SeqInfo: TsgcTraderBookSeqInfo;
  end;

  { an item of the orders channel (or of a REST order list). Order sizes are
    base units. HasFill when fillSz > 0: Fill holds the last fill (fillPx,
    fillSz, fillFee flipped to a cost, fillFeeCcy, maker when execType = M,
    fillTime). UnknownType: ordType without a unified mapping (totLimit). }
  TsgcTraderOKXOrderUpdate = record
    InstId: string;
    InstType: TsgcTraderOKXInstType;
    Order: TsgcTraderOrder;
    UnknownType: Boolean;
    HasFill: Boolean;
    Fill: TsgcTraderFill;
    { the order placed by a triggered algo order: its clOrdId is empty,
      ClientOrderId is the algoClOrdId of the algo order }
    FromAlgo: Boolean;
  end;

  { an item of the orders-algo channel or of a REST algo order answer
    (GET /trade/order-algo, /trade/orders-algo-pending), conditional orders
    only. Order: ClientOrderId = algoClOrdId, ExchangeOrderId = algoId, the
    kind from slTriggerPx (stop) or tpTriggerPx (take profit, when there is
    no stop loss: OKX runs the stop loss only when both are set), slOrdPx or
    tpOrdPx -1 for the market kinds, StopPrice = the trigger, Price = the
    order price, sizes in base units. State as sent: live (tosNew),
    effective and partially_effective (Triggered, ChildOrdId = ordId or the
    first of ordIdList), canceled, order_failed and partially_failed
    (tosRejected with the failCode), any other tosUnknown. UnknownType: not
    conditional, no trigger, or sized in the quote currency. }
  TsgcTraderOKXAlgoUpdate = record
    InstId: string;
    Order: TsgcTraderOrder;
    State: string;
    Triggered: Boolean;
    ChildOrdId: string;
    UnknownType: Boolean;
  end;

  { Contracts: pos as sent (signed in net mode). Position.Qty is base units,
    signed (long positive, posSide short negative); Position.Margin is the
    isolated margin of an isolated position, else imr. }
  TsgcTraderOKXPosition = record
    InstId: string;
    PosSide: string;
    Contracts: TsgcTraderDecimal;
    Position: TsgcTraderPosition;
  end;

  TsgcTraderOKXEventReply = record
    Event: string;
    Code: Integer;
    Msg: string;
    ConnId: string;
    Id: string;
    Channel: string;
    InstId: string;
    Reason: TsgcTraderBinanceErrorReason;
  end;

  { venue maps }
function sgcTraderOKXToInstType(const S: string): TsgcTraderOKXInstType;
function sgcTraderOKXToChannel(const S: string): TsgcTraderOKXChannel;
{ the codes of the OKX error table that map to the hub refusal reasons }
function sgcTraderOKXErrorReason(aCode: Integer): TsgcTraderBinanceErrorReason;
{ market, limit, post_only, fok, ioc, optimal_limit_ioc; False (totLimit,
  ttfGTC) for the others }
function sgcTraderOKXToOrderType(const S: string;
  out aType: TsgcTraderOrderType;
  out aTimeInForce: TsgcTraderTimeInForce): Boolean;
function sgcTraderOKXToOrderStatus(const S: string): TsgcTraderOrderStatus;

{ symbols: "BTC-USDT" is BTC/USDT, "BTC-USDT-SWAP" is BTC/USDT:USDT (and
  USDC); other forms (inverse, dated) give False or '' }
function sgcTraderOKXInstIdToSymbol(const aInstId: string;
  out aSymbol: TsgcTraderSymbol): Boolean;
function sgcTraderOKXSymbolToInstId(const aSymbol: TsgcTraderSymbol): string;

{ contracts (see the contract rule above) }
function sgcTraderOKXContractsToBase(const aContracts,
  aCtVal: TsgcTraderDecimal; out aBase: TsgcTraderDecimal): Boolean;
function sgcTraderOKXBaseToContracts(const aBase, aCtVal: TsgcTraderDecimal;
  out aContracts: TsgcTraderDecimal): Boolean;
{ the sz text of an order of aQty base units; False when aQty is not
  positive or not on the LotStep grid }
function sgcTraderOKXQtyToSize(const aInstrument: TsgcTraderInstrument;
  const aQty: TsgcTraderDecimal; out aSize: string): Boolean;

{ clOrdId: 1 to 32 letters and digits (case sensitive) }
function sgcTraderOKXIsValidClientOrderId(const S: string): Boolean;
{ drops the characters OKX refuses and keeps the first 32 }
function sgcTraderOKXToClientOrderId(const S: string): string;

{ REST }
{ False when aBody is the success answer (code 0 and every sCode 0) or not
  an OKX envelope }
function sgcTraderOKXParseError(const aBody: string;
  out aError: TsgcTraderOKXError): Boolean;
{ POST /api/v5/trade/order (also cancel and amend, and the WebSocket op
  replies): True when accepted; aAck holds ordId, clOrdId and ts either way }
function sgcTraderOKXParseOrderAck(const aBody: string;
  out aAck: TsgcTraderOKXOrderAck; out aError: TsgcTraderOKXError): Boolean;
{ GET /api/v5/public/instruments (SPOT or SWAP) }
function sgcTraderOKXParseInstruments(const aBody, aBrokerId: string;
  var aSkipped: TsgcTraderOKXSkipped): TArray<TsgcTraderOKXInstrumentInfo>;
{ GET /api/v5/account/trade-fee: the feeGroup item of aGroupId (the
  instrument groupId), else the maker and taker of the answer; the rates
  are flipped to costs (positive when charged) }
function sgcTraderOKXParseTradeFee(const aBody, aGroupId: string;
  out aMaker, aTaker: TsgcTraderDecimal): Boolean;

{ REST and WebSocket market data (scanner) }
{ /market/ticker, /market/tickers and the tickers channel: the item of
  aMarket.InstId; False when there is none. SWAP bidSz, askSz are converted
  to base units; Volume24h is base units (vol24h for SPOT, volCcy24h for
  SWAP) and QuoteVolume24h quote units (volCcy24h for SPOT, volCcy24h x
  last for SWAP) }
function sgcTraderOKXParseTicker(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aTicker: TsgcTraderTicker): Boolean;
function sgcTraderOKXParseBooks(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aBook: TsgcTraderOKXBook): Boolean;
{ /market/trades (newest first) and the trades channel: oldest first }
function sgcTraderOKXParseTrades(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aTrades: TArray<TsgcTraderTrade>;
  out aCount: Integer): Boolean;
{ /market/candles, /market/history-candles (newest first) and candle<bar>:
  oldest first; Closed = confirm 1; Volume base units (vol for SPOT, volCcy
  for SWAP) }
function sgcTraderOKXParseCandles(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aCandles: TArray<TsgcTraderCandle>;
  out aCount: Integer): Boolean;
{ mark-price channel: sets Symbol and MarkPrice }
function sgcTraderOKXParseMarkPrice(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aFunding: TsgcTraderFunding): Boolean;
{ funding-rate channel and /public/funding-rate: sets Symbol, Rate
  (fundingRate) and NextTime (fundingTime, the next settlement) }
function sgcTraderOKXParseFundingRate(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aFunding: TsgcTraderFunding): Boolean;

{ book sequence and checksum }
function sgcTraderOKXCheckSeq(aLastSeqId: Int64; const aBook: TsgcTraderOKXBook)
  : TsgcTraderOKXSeqCheck;
function sgcTraderOKXCrc32(const S: string): Cardinal;
{ the checksum string of the first 25 levels, prices and sizes in canonical
  form (OKX sends them so) }
function sgcTraderOKXChecksumText(const aBids,
  aAsks: array of TsgcTraderBookLevel;
  const aMarket: TsgcTraderOKXMarket): string;
function sgcTraderOKXBookChecksum(const aBids,
  aAsks: array of TsgcTraderBookLevel;
  const aMarket: TsgcTraderOKXMarket): Integer;
{ True when aSent is 0 (deprecated, not verified) or equals the checksum }
function sgcTraderOKXChecksumMatches(aSent: Integer;
  const aBids, aAsks: array of TsgcTraderBookLevel;
  const aMarket: TsgcTraderOKXMarket): Boolean;

{ WebSocket }
{ False only for malformed JSON }
function sgcTraderOKXRoute(const aText: string;
  out aRoute: TsgcTraderOKXRoute): Boolean;
{ login, subscribe, unsubscribe, error and notice replies }
function sgcTraderOKXParseEventReply(const aText: string;
  out aReply: TsgcTraderOKXEventReply): Boolean;
{ items of other instTypes or of instruments not in the registry are
  skipped and counted }
{ the orders-algo channel and the REST algo order answers }
function sgcTraderOKXParseAlgoOrders(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aUpdates: TArray<TsgcTraderOKXAlgoUpdate>; out aSkipped: Integer)
  : Boolean;
{ place, amend and cancel algo answers: OrdId is the algoId, ClOrdId the
  algoClOrdId; False with aError on a refusal }
function sgcTraderOKXParseAlgoAck(const aBody: string;
  out aAck: TsgcTraderOKXOrderAck; out aError: TsgcTraderOKXError): Boolean;
function sgcTraderOKXParseOrders(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aUpdates: TArray<TsgcTraderOKXOrderUpdate>;
  out aSkipped: Integer): Boolean;
{ GET /api/v5/trade/fills: a fill per record (fillSz in base units, fillPx,
  fee flipped to a cost, feeCcy, maker when execType = M, fillTime);
  records of an instrument not listed are counted in aSkipped }
function sgcTraderOKXParseFills(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments; out aFills: TArray<TsgcTraderFill>;
  out aSkipped: Integer): Boolean;
function sgcTraderOKXParsePositions(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aPositions: TArray<TsgcTraderOKXPosition>; out aSkipped: Integer)
  : Boolean;
{ account channel and /account/balance: Free = availBal, Locked =
  frozenBal; currencies with both zero are skipped; aTime = uTime }
function sgcTraderOKXParseAccount(const aText: string;
  out aBalances: TArray<TsgcTraderBalance>; out aTime: Int64): Boolean;

implementation

type
  TDoRoot = record
    Code: Int64;
    Snapshot: Boolean;
  end;

var
  GCrcTable: array [0 .. 255] of Cardinal;

procedure DoInitCrcTable;
var
  i, j: Integer;
  vValue: Cardinal;
begin
  for i := 0 to 255 do
  begin
    vValue := Cardinal(i);
    for j := 0 to 7 do
      if (vValue and 1) <> 0 then
        vValue := (vValue shr 1) xor $EDB88320
      else
        vValue := vValue shr 1;
    GCrcTable[i] := vValue;
  end;
end;

function DoRange(const S: string): TsgcTraderJSONScanRange;
begin
  Result.Text := PChar(S);
  Result.Len := Length(S);
  Result.Escaped := False;
end;

function DoRangeStarts(const aRange: TsgcTraderJSONScanRange;
  const aPrefix: string): Boolean;
var
  i: Integer;
begin
  Result := (not aRange.Escaped) and (aRange.Len >= Length(aPrefix));
  if Result then
    for i := 1 to Length(aPrefix) do
      if aRange.Text[i - 1] <> aPrefix[i] then
        Exit(False);
end;

function DoOne: TsgcTraderDecimal;
begin
  Result := TsgcTraderDecimal.Create(1);
end;

{ exact product; False on overflow or more than 18 decimals }
function DoMul(const A, B: TsgcTraderDecimal;
  out aResult: TsgcTraderDecimal): Boolean;
var
  vMantissa: Int64;
  vScale: Integer;
begin
  Result := False;
  aResult := TsgcTraderDecimal.Zero;
  if (A.Mantissa <> 0) and (System.Abs(B.Mantissa) > High(Int64)
    div System.Abs(A.Mantissa)) then
    Exit;
  vMantissa := A.Mantissa * B.Mantissa;
  vScale := A.Scale + B.Scale;
  while (vScale > 0) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(vScale);
  end;
  if vScale > 18 then
    Exit;
  aResult := TsgcTraderDecimal.Create(vMantissa, vScale);
  Result := True;
end;

{ exact quotient with the smallest scale; False when it does not exist
  within 18 decimals }
function DoDiv(const A, B: TsgcTraderDecimal;
  out aResult: TsgcTraderDecimal): Boolean;
var
  k, e, i: Integer;
  vNum: Int64;
  vOK: Boolean;
begin
  Result := False;
  aResult := TsgcTraderDecimal.Zero;
  if B.Mantissa = 0 then
    Exit;
  for k := 0 to 18 do
  begin
    e := B.Scale + k - A.Scale;
    vNum := A.Mantissa;
    vOK := True;
    if e >= 0 then
    begin
      for i := 1 to e do
      begin
        if System.Abs(vNum) > High(Int64) div 10 then
        begin
          vOK := False;
          Break;
        end;
        vNum := vNum * 10;
      end;
    end
    else
    begin
      for i := 1 to -e do
      begin
        if vNum mod 10 <> 0 then
        begin
          vOK := False;
          Break;
        end;
        vNum := vNum div 10;
      end;
    end;
    if vOK and (vNum mod B.Mantissa = 0) then
    begin
      aResult := TsgcTraderDecimal.Create(vNum div B.Mantissa, k);
      Exit(True);
    end;
  end;
end;

{ System.JSON helpers (cold path) }

function DoParseRoot(const aBody, aWhat: string): TJSONValue;
begin
  Result := TJSONValue.ParseJSONValue(aBody, True);
  if Result = nil then
    raise EsgcTraderOKX.CreateFmt('%s: invalid JSON', [aWhat]);
end;

function DoObj(aValue: TJSONValue; const aWhat: string): TJSONObject;
begin
  if not(aValue is TJSONObject) then
    raise EsgcTraderOKX.CreateFmt('%s: object expected', [aWhat]);
  Result := TJSONObject(aValue);
end;

function DoArr(aValue: TJSONValue; const aWhat: string): TJSONArray;
begin
  if not(aValue is TJSONArray) then
    raise EsgcTraderOKX.CreateFmt('%s: array expected', [aWhat]);
  Result := TJSONArray(aValue);
end;

function DoStrOpt(aObject: TJSONObject; const aName, aDefault: string): string;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if vValue is TJSONString then
    Result := TJSONString(vValue).Value
  else if vValue is TJSONBool then
    Result := LowerCase(vValue.ToString)
  else
    Result := aDefault;
end;

function DoStr(aObject: TJSONObject; const aName: string): string;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if not(vValue is TJSONString) then
    raise EsgcTraderOKX.CreateFmt('"%s" missing', [aName]);
  Result := TJSONString(vValue).Value;
end;

{ "code" and "sCode" come as strings ("0", "51121") or numbers }
function DoTryCode(aObject: TJSONObject; const aName: string;
  out aCode: Integer): Boolean;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if vValue is TJSONNumber then
  begin
    aCode := TJSONNumber(vValue).AsInt;
    Exit(True);
  end;
  Result := (vValue is TJSONString) and
    TryStrToInt(TJSONString(vValue).Value, aCode);
  if not Result then
    aCode := 0;
end;

{ int64 sent as a string ("1597026383085") or a number; 0 when absent }
function DoInt64Opt(aObject: TJSONObject; const aName: string): Int64;
var
  vValue: TJSONValue;
begin
  vValue := aObject.GetValue(aName);
  if vValue is TJSONNumber then
    Result := TJSONNumber(vValue).AsInt64
  else if vValue is TJSONString then
    Result := StrToInt64Def(TJSONString(vValue).Value, 0)
  else
    Result := 0;
end;

function DoTextDec(const aText, aName: string): TsgcTraderDecimal;
begin
  if not TsgcTraderDecimal.TryParse(aText, Result) then
    raise EsgcTraderOKX.CreateFmt('"%s": invalid decimal "%s"', [aName, aText]);
end;

function DoDecOpt(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
var
  vText: string;
begin
  vText := DoStrOpt(aObject, aName, '');
  if vText = '' then
    Result := TsgcTraderDecimal.Zero
  else
    Result := DoTextDec(vText, aName);
end;

function DoDec(aObject: TJSONObject; const aName: string): TsgcTraderDecimal;
begin
  Result := DoTextDec(DoStr(aObject, aName), aName);
end;

{ display and balance values may carry more decimals than 18 (or more than
  fit in Int64 with them): the extra decimals are cut, never rounded up }
function DoDecLoose(aObject: TJSONObject; const aName: string)
  : TsgcTraderDecimal;
var
  vText: string;
begin
  vText := DoStrOpt(aObject, aName, '');
  if vText = '' then
    Exit(TsgcTraderDecimal.Zero);
  while not TsgcTraderDecimal.TryParse(vText, Result) do
  begin
    if (Pos('.', vText) = 0) or (Pos('e', LowerCase(vText)) > 0) then
      raise EsgcTraderOKX.CreateFmt('"%s": invalid decimal "%s"',
        [aName, vText]);
    SetLength(vText, Length(vText) - 1);
  end;
end;

function DoDoubleOpt(aObject: TJSONObject; const aName: string): Double;
var
  vText: string;
begin
  vText := DoStrOpt(aObject, aName, '');
  if vText = '' then
    Result := 0
  else if not sgcTraderJSONScanToDouble(PChar(vText), Length(vText), Result)
  then
    raise EsgcTraderOKX.CreateFmt('"%s": invalid number "%s"', [aName, vText]);
end;

{ the "data" array of a REST answer or a push; raises when "code" is set
  and not 0 }
function DoDataArray(aRoot: TJSONValue; const aWhat: string): TJSONArray;
var
  vObject: TJSONObject;
  vCode: Integer;
begin
  vObject := DoObj(aRoot, aWhat);
  if DoTryCode(vObject, 'code', vCode) and (vCode <> 0) then
    raise EsgcTraderOKX.CreateFmt('%s: OKX error %d %s',
      [aWhat, vCode, DoStrOpt(vObject, 'msg', '')]);
  Result := DoArr(vObject.GetValue('data'), aWhat);
end;

function DoContractSize(const aInstrument: TsgcTraderInstrument)
  : TsgcTraderDecimal;
begin
  if aInstrument.ContractSize.Sign > 0 then
    Result := aInstrument.ContractSize
  else
    Result := DoOne;
end;

{ a size in contracts (SWAP) or base units (SPOT) to base units }
function DoSizeOpt(aObject: TJSONObject; const aName: string;
  const aContract: TsgcTraderDecimal): TsgcTraderDecimal;
begin
  if not DoMul(DoDecOpt(aObject, aName), aContract, Result) then
    raise EsgcTraderOKX.CreateFmt('"%s": size out of range', [aName]);
end;

function DoTryInstrument(const aBrokerId: string;
  aInstruments: TsgcTraderInstruments; aInstType: TsgcTraderOKXInstType;
  const aInstId: string; out aInstrument: TsgcTraderInstrument): Boolean;
begin
  Result := False;
  aInstrument := Default (TsgcTraderInstrument);
  if aInstruments = nil then
    Exit;
  case aInstType of
    oitSpot:
      Result := aInstruments.TryGetByNative(aBrokerId, tmkSpot, aInstId,
        aInstrument);
    oitSwap:
      Result := aInstruments.TryGetByNative(aBrokerId, tmkLinearPerp, aInstId,
        aInstrument);
  end;
end;

function DoSideOf(const S: string): TsgcTraderSide;
begin
  if S = 'buy' then
    Result := tsBuy
  else if S = 'sell' then
    Result := tsSell
  else
    raise EsgcTraderOKX.CreateFmt('"side": unknown value "%s"', [S]);
end;

{ scanner helpers (hot path) }

function DoReadDouble(var aScan: TsgcTraderJSONScan;
  out aValue: Double): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  aValue := 0;
  Result := aScan.ReadText(vText);
  if Result and (vText.Len > 0) then
    Result := vText.TryToDouble(aValue);
end;

function DoReadInt(var aScan: TsgcTraderJSONScan; out aValue: Int64): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  aValue := 0;
  Result := aScan.ReadText(vText);
  if Result and (vText.Len > 0) then
    Result := vText.TryToInt64(aValue);
end;

{ a root member other than "data": "code" (REST, replies) and "action" }
function DoRootMember(var aScan: TsgcTraderJSONScan;
  const aKey: TsgcTraderJSONScanRange; var aRoot: TDoRoot): Boolean;
var
  vText: TsgcTraderJSONScanRange;
begin
  if aKey.Match('code') then
    Result := DoReadInt(aScan, aRoot.Code)
  else if aKey.Match('action') then
  begin
    Result := aScan.ReadString(vText);
    if Result then
      aRoot.Snapshot := vText.Match('snapshot');
  end
  else
    Result := aScan.SkipValue;
end;

function DoReadLevels(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderOKXMarket; var aLevels: TArray<TsgcTraderBookLevel>;
  out aCount: Integer): Boolean;
var
  vFirst, vField: Boolean;
  vText: TsgcTraderJSONScanRange;
begin
  Result := False;
  aCount := 0;
  if not aScan.BeginArray then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextElement(vFirst) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if not aScan.BeginArray then
      Exit;
    if aCount >= Length(aLevels) then
      SetLength(aLevels, aCount * 2 + 16);
    vField := True;
    if (aScan.NextElement(vField) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.Price, aLevels[aCount].PriceTicks) then
      Exit;
    if (aScan.NextElement(vField) <> jssItem) or not aScan.ReadText(vText) or
      not vText.TryToTicks(aMarket.Qty, aLevels[aCount].QtyLots) then
      Exit;
    // deprecated liquidated orders and the order count
    repeat
      case aScan.NextElement(vField) of
        jssError:
          Exit;
        jssEnd:
          Break;
      end;
      if not aScan.SkipValue then
        Exit;
    until False;
    Inc(aCount);
  until False;
  Result := True;
end;

{ TsgcTraderOKXRoute }

function TsgcTraderOKXRoute.InstIdIs(const aInstId: string): Boolean;
var
  i: Integer;
begin
  Result := Length(aInstId) = InstIdLen;
  if Result then
    for i := 1 to InstIdLen do
      if InstIdChars[i - 1] <> aInstId[i] then
        Exit(False);
end;

function TsgcTraderOKXRoute.InstId: string;
begin
  SetString(Result, PChar(@InstIdChars[0]), InstIdLen);
end;

function TsgcTraderOKXRoute.ChannelName: string;
begin
  SetString(Result, PChar(@ChannelChars[0]), ChannelLen);
end;

function TsgcTraderOKXRoute.CandleBar: string;
begin
  if Channel = ocCandle then
    Result := Copy(ChannelName, 7, MaxInt)
  else
    Result := '';
end;

{ TsgcTraderOKXMarket }

function TsgcTraderOKXMarket.Init(const aInstrument
  : TsgcTraderInstrument): Boolean;
begin
  Self := Default (TsgcTraderOKXMarket);
  Result := False;
  if aInstrument.NativeSymbol = '' then
    Exit;
  InstId := aInstrument.NativeSymbol;
  Symbol := aInstrument.Symbol.ToString;
  Kind := aInstrument.Kind;
  PriceTick := aInstrument.PriceTick;
  LotStep := aInstrument.LotStep;
  ContractValue := DoContractSize(aInstrument);
  if not DoDiv(LotStep, ContractValue, WireLotStep) then
    Exit;
  Result := (PriceTick.Sign > 0) and (WireLotStep.Sign > 0) and
    Price.Init(PriceTick) and Qty.Init(WireLotStep);
end;

{ TsgcTraderOKXSkipped }

function TsgcTraderOKXSkipped.Total: Integer;
begin
  Result := Inverse + Futures + Option + Other;
end;

{ TsgcTraderOKXBook }

procedure TsgcTraderOKXBook.Init(aCapacity: Integer);
begin
  Time := 0;
  SeqId := 0;
  PrevSeqId := -1;
  Checksum := 0;
  IsSnapshot := False;
  SetLength(Bids, aCapacity);
  SetLength(Asks, aCapacity);
  BidCount := 0;
  AskCount := 0;
end;

function TsgcTraderOKXBook.SeqInfo: TsgcTraderBookSeqInfo;
begin
  Result := Default (TsgcTraderBookSeqInfo);
  Result.Seq := SeqId;
  Result.PrevSeq := PrevSeqId;
  Result.IsSnapshot := IsSnapshot;
  Result.EventTime := Time;
end;

{ venue maps }

function sgcTraderOKXToInstType(const S: string): TsgcTraderOKXInstType;
begin
  if S = 'SPOT' then
    Result := oitSpot
  else if S = 'MARGIN' then
    Result := oitMargin
  else if S = 'SWAP' then
    Result := oitSwap
  else if S = 'FUTURES' then
    Result := oitFutures
  else if S = 'OPTION' then
    Result := oitOption
  else
    Result := oitUnknown;
end;

function DoChannelOf(const aName: TsgcTraderJSONScanRange)
  : TsgcTraderOKXChannel;
begin
  if aName.Match('books') then
    Result := ocBooks
  else if aName.Match('trades') then
    Result := ocTrades
  else if aName.Match('tickers') then
    Result := ocTickers
  else if aName.Match('mark-price') then
    Result := ocMarkPrice
  else if aName.Match('funding-rate') then
    Result := ocFundingRate
  else if aName.Match('orders') then
    Result := ocOrders
  else if aName.Match('orders-algo') then
    Result := ocOrdersAlgo
  else if aName.Match('positions') then
    Result := ocPositions
  else if aName.Match('account') then
    Result := ocAccount
  else if aName.Match('balance_and_position') then
    Result := ocBalanceAndPosition
  else if (aName.Len > 6) and DoRangeStarts(aName, 'candle') then
    Result := ocCandle
  else
    Result := ocUnknown;
end;

function sgcTraderOKXToChannel(const S: string): TsgcTraderOKXChannel;
begin
  Result := DoChannelOf(DoRange(S));
end;

function sgcTraderOKXErrorReason(aCode: Integer): TsgcTraderBinanceErrorReason;
begin
  case aCode of
    50011, 50061, 60014:
      Result := berRateLimit;
    50102, 50112, 60006:
      Result := berTimestamp;
    51022, 51024, 51131, 51169:
      Result := berOrderRejected;
    // ... 51416: an algo order already triggered, 51527: the stop order
    // ... does not exist
    51400, 51416, 51503, 51527, 51603:
      Result := berUnknownOrder;
    51006, 51020, 51120, 51121, 51137, 51201:
      Result := berFilterFailure;
  else
    Result := berOther;
  end;
end;

function sgcTraderOKXToOrderType(const S: string;
  out aType: TsgcTraderOrderType;
  out aTimeInForce: TsgcTraderTimeInForce): Boolean;
begin
  Result := True;
  aType := totLimit;
  aTimeInForce := ttfGTC;
  if S = 'market' then
    aType := totMarket
  else if S = 'limit' then
    aType := totLimit
  else if S = 'post_only' then
    aTimeInForce := ttfPostOnly
  else if S = 'fok' then
    aTimeInForce := ttfFOK
  else if S = 'ioc' then
    aTimeInForce := ttfIOC
  else if S = 'optimal_limit_ioc' then
  begin
    aType := totMarket;
    aTimeInForce := ttfIOC;
  end
  else
    Result := False;
end;

function sgcTraderOKXToOrderStatus(const S: string): TsgcTraderOrderStatus;
begin
  if S = 'live' then
    Result := tosNew
  else if S = 'partially_filled' then
    Result := tosPartiallyFilled
  else if S = 'filled' then
    Result := tosFilled
  else if (S = 'canceled') or (S = 'mmp_canceled') then
    Result := tosCanceled
  else
    Result := tosUnknown;
end;

{ symbols }

function sgcTraderOKXInstIdToSymbol(const aInstId: string;
  out aSymbol: TsgcTraderSymbol): Boolean;
var
  vParts: TArray<string>;
begin
  aSymbol := Default (TsgcTraderSymbol);
  vParts := aInstId.Split(['-']);
  Result := False;
  if Length(vParts) = 2 then
  begin
    aSymbol.Base := vParts[0];
    aSymbol.Quote := vParts[1];
    aSymbol.Kind := tmkSpot;
  end
  else if (Length(vParts) = 3) and (vParts[2] = 'SWAP') and
    ((vParts[1] = 'USDT') or (vParts[1] = 'USDC')) then
  begin
    aSymbol.Base := vParts[0];
    aSymbol.Quote := vParts[1];
    aSymbol.Settle := vParts[1];
    aSymbol.Kind := tmkLinearPerp;
  end
  else
    Exit;
  Result := (aSymbol.Base <> '') and (aSymbol.Quote <> '');
  if not Result then
    aSymbol := Default (TsgcTraderSymbol);
end;

function sgcTraderOKXSymbolToInstId(const aSymbol: TsgcTraderSymbol): string;
begin
  Result := '';
  if (aSymbol.Base = '') or (aSymbol.Quote = '') then
    Exit;
  case aSymbol.Kind of
    tmkSpot:
      Result := aSymbol.Base + '-' + aSymbol.Quote;
    tmkLinearPerp:
      if (aSymbol.Settle = aSymbol.Quote) and
        ((aSymbol.Quote = 'USDT') or (aSymbol.Quote = 'USDC')) then
        Result := aSymbol.Base + '-' + aSymbol.Quote + '-SWAP';
  end;
end;

{ contracts }

function sgcTraderOKXContractsToBase(const aContracts,
  aCtVal: TsgcTraderDecimal; out aBase: TsgcTraderDecimal): Boolean;
begin
  Result := (aCtVal.Sign > 0) and DoMul(aContracts, aCtVal, aBase);
end;

function sgcTraderOKXBaseToContracts(const aBase, aCtVal: TsgcTraderDecimal;
  out aContracts: TsgcTraderDecimal): Boolean;
begin
  Result := (aCtVal.Sign > 0) and DoDiv(aBase, aCtVal, aContracts);
end;

function sgcTraderOKXQtyToSize(const aInstrument: TsgcTraderInstrument;
  const aQty: TsgcTraderDecimal; out aSize: string): Boolean;
var
  vTicks: Int64;
  vContracts: TsgcTraderDecimal;
begin
  aSize := '';
  Result := (aQty.Sign > 0) and ((aInstrument.LotStep.Sign <= 0) or
    aQty.TryToTicks(aInstrument.LotStep, vTicks)) and
    sgcTraderOKXBaseToContracts(aQty, DoContractSize(aInstrument), vContracts);
  if Result then
    aSize := vContracts.ToString;
end;

{ client order id }

function sgcTraderOKXIsValidClientOrderId(const S: string): Boolean;
var
  i: Integer;
begin
  Result := (Length(S) >= 1) and (Length(S) <= CS_SGCTRADER_OKX_CLORDID_MAX);
  if Result then
    for i := 1 to Length(S) do
      if not CharInSet(S[i], ['0' .. '9', 'A' .. 'Z', 'a' .. 'z']) then
        Exit(False);
end;

function sgcTraderOKXToClientOrderId(const S: string): string;
var
  i: Integer;
begin
  Result := '';
  for i := 1 to Length(S) do
    if CharInSet(S[i], ['0' .. '9', 'A' .. 'Z', 'a' .. 'z']) then
    begin
      Result := Result + S[i];
      if Length(Result) = CS_SGCTRADER_OKX_CLORDID_MAX then
        Break;
    end;
end;

{ REST }

function sgcTraderOKXParseError(const aBody: string;
  out aError: TsgcTraderOKXError): Boolean;
var
  vRoot, vData, vItem: TJSONValue;
  vObject: TJSONObject;
  vCode: Integer;
begin
  Result := False;
  aError := Default (TsgcTraderOKXError);
  vRoot := TJSONValue.ParseJSONValue(aBody, True);
  if vRoot = nil then
    Exit;
  try
    if not(vRoot is TJSONObject) then
      Exit;
    vObject := TJSONObject(vRoot);
    if not DoTryCode(vObject, 'code', vCode) then
      Exit;
    aError.Code := vCode;
    aError.Msg := DoStrOpt(vObject, 'msg', '');
    vData := vObject.GetValue('data');
    if vData is TJSONArray then
      for vItem in TJSONArray(vData) do
        if (vItem is TJSONObject) and DoTryCode(TJSONObject(vItem), 'sCode',
          vCode) and (vCode <> 0) then
        begin
          aError.SCode := vCode;
          aError.SMsg := DoStrOpt(TJSONObject(vItem), 'sMsg', '');
          Break;
        end;
    Result := (aError.Code <> 0) or (aError.SCode <> 0);
    if not Result then
      aError := Default (TsgcTraderOKXError)
    else if aError.SCode <> 0 then
      aError.Reason := sgcTraderOKXErrorReason(aError.SCode)
    else
      aError.Reason := sgcTraderOKXErrorReason(aError.Code);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderOKXParseOrderAck(const aBody: string;
  out aAck: TsgcTraderOKXOrderAck; out aError: TsgcTraderOKXError): Boolean;
var
  vRoot, vData: TJSONValue;
  vItem: TJSONObject;
begin
  aAck := Default (TsgcTraderOKXOrderAck);
  vRoot := DoParseRoot(aBody, 'order');
  try
    vData := DoObj(vRoot, 'order').GetValue('data');
    if (vData is TJSONArray) and (TJSONArray(vData).Count > 0) then
    begin
      vItem := DoObj(TJSONArray(vData).Items[0], 'order');
      aAck.OrdId := DoStrOpt(vItem, 'ordId', '');
      aAck.ClOrdId := DoStrOpt(vItem, 'clOrdId', '');
      aAck.Time := DoInt64Opt(vItem, 'ts');
    end;
  finally
    vRoot.Free;
  end;
  Result := not sgcTraderOKXParseError(aBody, aError) and (aAck.OrdId <> '');
end;

function DoInstrumentOf(aObject: TJSONObject; const aBrokerId: string;
  var aSkipped: TsgcTraderOKXSkipped;
  out aInfo: TsgcTraderOKXInstrumentInfo): Boolean;
var
  vSymbol: TsgcTraderSymbol;
  vContract, vMult, vMax: TsgcTraderDecimal;
  vCtType: string;
begin
  Result := False;
  aInfo := Default (TsgcTraderOKXInstrumentInfo);
  aInfo.InstType := sgcTraderOKXToInstType(DoStrOpt(aObject, 'instType', ''));
  case aInfo.InstType of
    oitSpot, oitSwap:
      ;
    oitFutures:
      begin
        Inc(aSkipped.Futures);
        Exit;
      end;
    oitOption:
      begin
        Inc(aSkipped.Option);
        Exit;
      end;
  else
    begin
      Inc(aSkipped.Other);
      Exit;
    end;
  end;
  if aInfo.InstType = oitSwap then
  begin
    vCtType := DoStrOpt(aObject, 'ctType', '');
    if vCtType <> 'linear' then
    begin
      if vCtType = 'inverse' then
        Inc(aSkipped.Inverse)
      else
        Inc(aSkipped.Other);
      Exit;
    end;
  end;
  aInfo.Instrument.NativeSymbol := DoStr(aObject, 'instId');
  if not sgcTraderOKXInstIdToSymbol(aInfo.Instrument.NativeSymbol, vSymbol) or
    ((aInfo.InstType = oitSwap) <> (vSymbol.Kind = tmkLinearPerp)) or
    ((aInfo.InstType = oitSwap) and (DoStrOpt(aObject, 'settleCcy', '') <>
    vSymbol.Settle)) or ((aInfo.InstType = oitSpot) and
    ((DoStrOpt(aObject, 'baseCcy', '') <> vSymbol.Base) or (DoStrOpt(aObject,
    'quoteCcy', '') <> vSymbol.Quote))) then
  begin
    Inc(aSkipped.Other);
    Exit;
  end;
  aInfo.InstIdCode := DoInt64Opt(aObject, 'instIdCode');
  aInfo.GroupId := DoStrOpt(aObject, 'groupId', '');
  aInfo.NativeState := DoStrOpt(aObject, 'state', '');
  aInfo.TickSz := DoDec(aObject, 'tickSz');
  aInfo.LotSz := DoDec(aObject, 'lotSz');
  aInfo.MinSz := DoDecOpt(aObject, 'minSz');
  vContract := DoOne;
  if aInfo.InstType = oitSwap then
  begin
    aInfo.CtVal := DoDec(aObject, 'ctVal');
    vMult := DoDecOpt(aObject, 'ctMult');
    if vMult.IsZero then
      vMult := DoOne;
    if not DoMul(aInfo.CtVal, vMult, vContract) or (vContract.Sign <= 0) then
      raise EsgcTraderOKX.CreateFmt('"ctVal": invalid contract value of %s',
        [aInfo.Instrument.NativeSymbol]);
  end
  else
    aInfo.CtVal := vContract;
  aInfo.Instrument.BrokerId := aBrokerId;
  aInfo.Instrument.Symbol := vSymbol;
  aInfo.Instrument.Kind := vSymbol.Kind;
  aInfo.Instrument.PriceTick := aInfo.TickSz;
  aInfo.Instrument.ContractSize := vContract;
  if not(DoMul(aInfo.LotSz, vContract, aInfo.Instrument.LotStep) and
    DoMul(aInfo.MinSz, vContract, aInfo.Instrument.MinQty)) then
    raise EsgcTraderOKX.CreateFmt('"lotSz": out of range for %s',
      [aInfo.Instrument.NativeSymbol]);
  vMax := DoDecOpt(aObject, 'maxLmtSz');
  if not DoMul(vMax, vContract, aInfo.Instrument.MaxQty) then
    aInfo.Instrument.MaxQty := TsgcTraderDecimal.Zero;
  if aInfo.InstType = oitSwap then
  begin
    aInfo.Instrument.MaxLeverage := Trunc(DoDoubleOpt(aObject, 'lever'));
    sgcTraderSetFees(aInfo.Instrument,
      TsgcTraderDecimal.Parse(CS_SGCTRADER_OKX_SWAP_MAKER_FEE),
      TsgcTraderDecimal.Parse(CS_SGCTRADER_OKX_SWAP_TAKER_FEE), True);
  end
  else
    sgcTraderSetFees(aInfo.Instrument,
      TsgcTraderDecimal.Parse(CS_SGCTRADER_OKX_SPOT_MAKER_FEE),
      TsgcTraderDecimal.Parse(CS_SGCTRADER_OKX_SPOT_TAKER_FEE), True);
  if (aInfo.NativeState = 'live') and (aInfo.TickSz.Sign > 0) and
    (aInfo.LotSz.Sign > 0) then
    aInfo.Instrument.Status := tisTrading
  else if (aInfo.NativeState = 'suspend') or (aInfo.NativeState = 'preopen') or
    (aInfo.NativeState = 'test') then
    aInfo.Instrument.Status := tisHalted
  else
    aInfo.Instrument.Status := tisDelisted;
  Result := True;
end;

function sgcTraderOKXParseInstruments(const aBody, aBrokerId: string;
  var aSkipped: TsgcTraderOKXSkipped): TArray<TsgcTraderOKXInstrumentInfo>;
var
  vRoot, vItem: TJSONValue;
  vData: TJSONArray;
  vInfo: TsgcTraderOKXInstrumentInfo;
  vCount: Integer;
begin
  Result := nil;
  vRoot := DoParseRoot(aBody, 'instruments');
  try
    vData := DoDataArray(vRoot, 'instruments');
    SetLength(Result, vData.Count);
    vCount := 0;
    for vItem in vData do
      if DoInstrumentOf(DoObj(vItem, 'instrument'), aBrokerId, aSkipped, vInfo)
      then
      begin
        Result[vCount] := vInfo;
        Inc(vCount);
      end;
    SetLength(Result, vCount);
  finally
    vRoot.Free;
  end;
end;

function sgcTraderOKXParseTradeFee(const aBody, aGroupId: string;
  out aMaker, aTaker: TsgcTraderDecimal): Boolean;
var
  vRoot, vGroups, vGroup: TJSONValue;
  vData: TJSONArray;
  vItem: TJSONObject;
  vMaker, vTaker: string;
begin
  Result := False;
  aMaker := TsgcTraderDecimal.Zero;
  aTaker := TsgcTraderDecimal.Zero;
  vRoot := DoParseRoot(aBody, 'trade-fee');
  try
    vData := DoDataArray(vRoot, 'trade-fee');
    if vData.Count = 0 then
      Exit;
    vItem := DoObj(vData.Items[0], 'trade-fee');
    vMaker := DoStrOpt(vItem, 'maker', '');
    vTaker := DoStrOpt(vItem, 'taker', '');
    vGroups := vItem.GetValue('feeGroup');
    if (aGroupId <> '') and (vGroups is TJSONArray) then
      for vGroup in TJSONArray(vGroups) do
        if (vGroup is TJSONObject) and
          (DoStrOpt(TJSONObject(vGroup), 'groupId', '') = aGroupId) then
        begin
          vMaker := DoStrOpt(TJSONObject(vGroup), 'maker', '');
          vTaker := DoStrOpt(TJSONObject(vGroup), 'taker', '');
          Break;
        end;
    if (vMaker = '') or (vTaker = '') then
      Exit;
    aMaker := DoTextDec(vMaker, 'maker').Negate;
    aTaker := DoTextDec(vTaker, 'taker').Negate;
    Result := True;
  finally
    vRoot.Free;
  end;
end;

{ market data (scanner) }

function DoScanTicker(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderOKXMarket; var aTicker: TsgcTraderTicker;
  var aFound: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK, vMatch: Boolean;
  vTicker: TsgcTraderTicker;
  vOpen, vVol, vVolCcy: Double;
begin
  Result := False;
  vMatch := False;
  vTicker := aTicker;
  vOpen := 0;
  vVol := 0;
  vVolCcy := 0;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('instId') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK then
        vMatch := vText.Match(aMarket.InstId);
    end
    else if vKey.Match('last') then
      vOK := DoReadDouble(aScan, vTicker.Last)
    else if vKey.Match('bidPx') then
      vOK := DoReadDouble(aScan, vTicker.Bid)
    else if vKey.Match('askPx') then
      vOK := DoReadDouble(aScan, vTicker.Ask)
    else if vKey.Match('bidSz') then
      vOK := DoReadDouble(aScan, vTicker.BidQty)
    else if vKey.Match('askSz') then
      vOK := DoReadDouble(aScan, vTicker.AskQty)
    else if vKey.Match('open24h') then
      vOK := DoReadDouble(aScan, vOpen)
    else if vKey.Match('high24h') then
      vOK := DoReadDouble(aScan, vTicker.High24h)
    else if vKey.Match('low24h') then
      vOK := DoReadDouble(aScan, vTicker.Low24h)
    else if vKey.Match('vol24h') then
      vOK := DoReadDouble(aScan, vVol)
    else if vKey.Match('volCcy24h') then
      vOK := DoReadDouble(aScan, vVolCcy)
    else if vKey.Match('ts') then
      vOK := DoReadInt(aScan, vTicker.Time)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if vMatch then
  begin
    vTicker.Symbol := aMarket.Symbol;
    if aMarket.Kind = tmkLinearPerp then
    begin
      vTicker.BidQty := vTicker.BidQty * aMarket.ContractValue.ToDouble;
      vTicker.AskQty := vTicker.AskQty * aMarket.ContractValue.ToDouble;
      vTicker.Volume24h := vVolCcy;
      vTicker.QuoteVolume24h := vVolCcy * vTicker.Last;
    end
    else
    begin
      vTicker.Volume24h := vVol;
      vTicker.QuoteVolume24h := vVolCcy;
    end;
    if vOpen > 0 then
      vTicker.Change24hPct := (vTicker.Last - vOpen) / vOpen * 100
    else
      vTicker.Change24hPct := 0;
    aTicker := vTicker;
    aFound := True;
  end;
  Result := True;
end;

function sgcTraderOKXParseTicker(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aTicker: TsgcTraderTicker): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vElement, vOK, vFound: Boolean;
  vRoot: TDoRoot;
begin
  Result := False;
  vFound := False;
  vRoot := Default (TDoRoot);
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('data') then
    begin
      if not vScan.BeginArray then
        Exit;
      vElement := True;
      repeat
        case vScan.NextElement(vElement) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if not DoScanTicker(vScan, aMarket, aTicker, vFound) then
          Exit;
      until False;
      vOK := True;
    end
    else
      vOK := DoRootMember(vScan, vKey, vRoot);
    if not vOK then
      Exit;
  until False;
  Result := vScan.Finish and vFound and (vRoot.Code = 0);
end;

function DoScanBook(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderOKXMarket; var aBook: TsgcTraderOKXBook): Boolean;
var
  vKey: TsgcTraderJSONScanRange;
  vFirst, vOK: Boolean;
  vValue: Int64;
begin
  Result := False;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('bids') then
      vOK := DoReadLevels(aScan, aMarket, aBook.Bids, aBook.BidCount)
    else if vKey.Match('asks') then
      vOK := DoReadLevels(aScan, aMarket, aBook.Asks, aBook.AskCount)
    else if vKey.Match('ts') then
      vOK := DoReadInt(aScan, aBook.Time)
    else if vKey.Match('seqId') then
      vOK := DoReadInt(aScan, aBook.SeqId)
    else if vKey.Match('prevSeqId') then
      vOK := DoReadInt(aScan, aBook.PrevSeqId)
    else if vKey.Match('checksum') then
    begin
      vOK := DoReadInt(aScan, vValue);
      aBook.Checksum := Integer(vValue);
    end
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := True;
end;

function sgcTraderOKXParseBooks(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aBook: TsgcTraderOKXBook): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vElement, vOK: Boolean;
  vRoot: TDoRoot;
  vItems: Integer;
begin
  Result := False;
  vRoot := Default (TDoRoot);
  vItems := 0;
  aBook.Time := 0;
  aBook.SeqId := 0;
  aBook.PrevSeqId := -1;
  aBook.Checksum := 0;
  aBook.IsSnapshot := False;
  aBook.BidCount := 0;
  aBook.AskCount := 0;
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('data') then
    begin
      if not vScan.BeginArray then
        Exit;
      vElement := True;
      repeat
        case vScan.NextElement(vElement) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        Inc(vItems);
        if (vItems > 1) or not DoScanBook(vScan, aMarket, aBook) then
          Exit;
      until False;
      vOK := True;
    end
    else
      vOK := DoRootMember(vScan, vKey, vRoot);
    if not vOK then
      Exit;
  until False;
  aBook.IsSnapshot := vRoot.Snapshot or (aBook.PrevSeqId = -1);
  Result := vScan.Finish and (vItems = 1) and (vRoot.Code = 0);
end;

function DoScanTrade(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderOKXMarket; var aTrade: TsgcTraderTrade): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK, vMatch, vSide: Boolean;
  vTicks: Int64;
begin
  Result := False;
  vMatch := False;
  vSide := False;
  aTrade.Symbol := aMarket.Symbol;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('instId') then
    begin
      vOK := aScan.ReadString(vText);
      vMatch := vOK and vText.Match(aMarket.InstId);
    end
    else if vKey.Match('tradeId') then
    begin
      vOK := aScan.ReadText(vText);
      if vOK then
        aTrade.TradeId := vText.ToString;
    end
    else if vKey.Match('px') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToTicks(aMarket.Price, vTicks);
      if vOK then
        aTrade.Price := TsgcTraderDecimal.FromTicks(vTicks, aMarket.PriceTick);
    end
    else if vKey.Match('sz') then
    begin
      vOK := aScan.ReadText(vText) and vText.TryToTicks(aMarket.Qty, vTicks);
      if vOK then
        aTrade.Qty := TsgcTraderDecimal.FromTicks(vTicks, aMarket.LotStep);
    end
    else if vKey.Match('side') then
    begin
      vOK := aScan.ReadString(vText);
      if vOK then
      begin
        vSide := True;
        if vText.Match('buy') then
          aTrade.Side := tsBuy
        else if vText.Match('sell') then
          aTrade.Side := tsSell
        else
          vOK := False;
      end;
    end
    else if vKey.Match('ts') then
      vOK := DoReadInt(aScan, aTrade.Time)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  Result := vMatch and vSide;
end;

function sgcTraderOKXParseTrades(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aTrades: TArray<TsgcTraderTrade>;
  out aCount: Integer): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vElement, vOK: Boolean;
  vRoot: TDoRoot;
  vTrade: TsgcTraderTrade;
  i: Integer;
begin
  Result := False;
  aCount := 0;
  vRoot := Default (TDoRoot);
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('data') then
    begin
      if not vScan.BeginArray then
        Exit;
      vElement := True;
      repeat
        case vScan.NextElement(vElement) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if aCount >= Length(aTrades) then
          SetLength(aTrades, aCount * 2 + 8);
        aTrades[aCount] := Default (TsgcTraderTrade);
        if not DoScanTrade(vScan, aMarket, aTrades[aCount]) then
          Exit;
        Inc(aCount);
      until False;
      vOK := True;
    end
    else
      vOK := DoRootMember(vScan, vKey, vRoot);
    if not vOK then
      Exit;
  until False;
  Result := vScan.Finish and (vRoot.Code = 0);
  // trade ids grow with time: the REST answer is newest first
  if Result and (aCount > 1) and
    (StrToInt64Def(aTrades[0].TradeId, 0) > StrToInt64Def(aTrades[aCount - 1]
    .TradeId, 0)) then
    for i := 0 to aCount div 2 - 1 do
    begin
      vTrade := aTrades[i];
      aTrades[i] := aTrades[aCount - 1 - i];
      aTrades[aCount - 1 - i] := vTrade;
    end;
end;

function DoScanCandle(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderOKXMarket; out aCandle: TsgcTraderCandle): Boolean;
var
  vField: Boolean;
  vText: TsgcTraderJSONScanRange;
  vIndex: Integer;
  vVol, vVolCcy: Double;
begin
  Result := False;
  aCandle := Default (TsgcTraderCandle);
  vVol := 0;
  vVolCcy := 0;
  if not aScan.BeginArray then
    Exit;
  vIndex := 0;
  vField := True;
  repeat
    case aScan.NextElement(vField) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if not aScan.ReadText(vText) then
      Exit;
    case vIndex of
      0:
        if not vText.TryToInt64(aCandle.OpenTime) then
          Exit;
      1:
        if not vText.TryToDouble(aCandle.Open) then
          Exit;
      2:
        if not vText.TryToDouble(aCandle.High) then
          Exit;
      3:
        if not vText.TryToDouble(aCandle.Low) then
          Exit;
      4:
        if not vText.TryToDouble(aCandle.Close) then
          Exit;
      5:
        if not vText.TryToDouble(vVol) then
          Exit;
      6:
        if not vText.TryToDouble(vVolCcy) then
          Exit;
      8:
        aCandle.Closed := vText.Match('1');
    end;
    Inc(vIndex);
  until False;
  if aMarket.Kind = tmkLinearPerp then
    aCandle.Volume := vVolCcy
  else
    aCandle.Volume := vVol;
  Result := vIndex >= 7;
end;

function sgcTraderOKXParseCandles(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aCandles: TArray<TsgcTraderCandle>;
  out aCount: Integer): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vElement, vOK: Boolean;
  vRoot: TDoRoot;
  vCandle: TsgcTraderCandle;
  i: Integer;
begin
  Result := False;
  aCount := 0;
  vRoot := Default (TDoRoot);
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('data') then
    begin
      if not vScan.BeginArray then
        Exit;
      vElement := True;
      repeat
        case vScan.NextElement(vElement) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if aCount >= Length(aCandles) then
          SetLength(aCandles, aCount * 2 + 8);
        if not DoScanCandle(vScan, aMarket, aCandles[aCount]) then
          Exit;
        Inc(aCount);
      until False;
      vOK := True;
    end
    else
      vOK := DoRootMember(vScan, vKey, vRoot);
    if not vOK then
      Exit;
  until False;
  Result := vScan.Finish and (vRoot.Code = 0);
  if Result and (aCount > 1) and
    (aCandles[0].OpenTime > aCandles[aCount - 1].OpenTime) then
    for i := 0 to aCount div 2 - 1 do
    begin
      vCandle := aCandles[i];
      aCandles[i] := aCandles[aCount - 1 - i];
      aCandles[aCount - 1 - i] := vCandle;
    end;
end;

type
  TDoFundingField = (dffMarkPrice, dffFundingRate);

function DoScanFunding(var aScan: TsgcTraderJSONScan;
  const aMarket: TsgcTraderOKXMarket; aField: TDoFundingField;
  var aFunding: TsgcTraderFunding; var aFound: Boolean): Boolean;
var
  vKey, vText: TsgcTraderJSONScanRange;
  vFirst, vOK, vMatch: Boolean;
  vFunding: TsgcTraderFunding;
begin
  Result := False;
  vMatch := False;
  vFunding := aFunding;
  if not aScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case aScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('instId') then
    begin
      vOK := aScan.ReadString(vText);
      vMatch := vOK and vText.Match(aMarket.InstId);
    end
    else if (aField = dffMarkPrice) and vKey.Match('markPx') then
      vOK := DoReadDouble(aScan, vFunding.MarkPrice)
    else if (aField = dffFundingRate) and vKey.Match('fundingRate') then
      vOK := DoReadDouble(aScan, vFunding.Rate)
    else if (aField = dffFundingRate) and vKey.Match('fundingTime') then
      vOK := DoReadInt(aScan, vFunding.NextTime)
    else
      vOK := aScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if vMatch then
  begin
    vFunding.Symbol := aMarket.Symbol;
    aFunding := vFunding;
    aFound := True;
  end;
  Result := True;
end;

function DoParseFunding(const aText: string; const aMarket: TsgcTraderOKXMarket;
  aField: TDoFundingField; var aFunding: TsgcTraderFunding): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey: TsgcTraderJSONScanRange;
  vFirst, vElement, vOK, vFound: Boolean;
  vRoot: TDoRoot;
begin
  Result := False;
  vFound := False;
  vRoot := Default (TDoRoot);
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('data') then
    begin
      if not vScan.BeginArray then
        Exit;
      vElement := True;
      repeat
        case vScan.NextElement(vElement) of
          jssError:
            Exit;
          jssEnd:
            Break;
        end;
        if not DoScanFunding(vScan, aMarket, aField, aFunding, vFound) then
          Exit;
      until False;
      vOK := True;
    end
    else
      vOK := DoRootMember(vScan, vKey, vRoot);
    if not vOK then
      Exit;
  until False;
  Result := vScan.Finish and vFound and (vRoot.Code = 0);
end;

function sgcTraderOKXParseMarkPrice(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aFunding: TsgcTraderFunding): Boolean;
begin
  Result := DoParseFunding(aText, aMarket, dffMarkPrice, aFunding);
end;

function sgcTraderOKXParseFundingRate(const aText: string;
  const aMarket: TsgcTraderOKXMarket; var aFunding: TsgcTraderFunding): Boolean;
begin
  Result := DoParseFunding(aText, aMarket, dffFundingRate, aFunding);
end;

{ book sequence and checksum }

function sgcTraderOKXCheckSeq(aLastSeqId: Int64; const aBook: TsgcTraderOKXBook)
  : TsgcTraderOKXSeqCheck;
begin
  if aBook.IsSnapshot then
    Result := oscSnapshot
  else if aBook.PrevSeqId <> aLastSeqId then
    Result := oscGap
  else if aBook.SeqId = aBook.PrevSeqId then
    Result := oscHeartbeat
  else if aBook.SeqId < aBook.PrevSeqId then
    Result := oscReset
  else
    Result := oscInSequence;
end;

function sgcTraderOKXCrc32(const S: string): Cardinal;
var
  i: Integer;
  vValue: Cardinal;
begin
  vValue := $FFFFFFFF;
  for i := 1 to Length(S) do
    vValue := GCrcTable[(vValue xor Cardinal(Ord(S[i]))) and $FF]
      xor (vValue shr 8);
  Result := not vValue;
end;

function sgcTraderOKXChecksumText(const aBids,
  aAsks: array of TsgcTraderBookLevel;
  const aMarket: TsgcTraderOKXMarket): string;
var
  vBuilder: TStringBuilder;
  i: Integer;

  procedure DoAdd(const aLevel: TsgcTraderBookLevel);
  begin
    if vBuilder.Length > 0 then
      vBuilder.Append(':');
    vBuilder.Append(TsgcTraderDecimal.FromTicks(aLevel.PriceTicks,
      aMarket.PriceTick).ToString);
    vBuilder.Append(':');
    vBuilder.Append(TsgcTraderDecimal.FromTicks(aLevel.QtyLots,
      aMarket.WireLotStep).ToString);
  end;

begin
  vBuilder := TStringBuilder.Create;
  try
    for i := 0 to CS_SGCTRADER_OKX_CHECKSUM_DEPTH - 1 do
    begin
      if i < Length(aBids) then
        DoAdd(aBids[i]);
      if i < Length(aAsks) then
        DoAdd(aAsks[i]);
    end;
    Result := vBuilder.ToString;
  finally
    vBuilder.Free;
  end;
end;

function sgcTraderOKXBookChecksum(const aBids,
  aAsks: array of TsgcTraderBookLevel;
  const aMarket: TsgcTraderOKXMarket): Integer;
begin
  Result := Integer(sgcTraderOKXCrc32(sgcTraderOKXChecksumText(aBids, aAsks,
    aMarket)));
end;

function sgcTraderOKXChecksumMatches(aSent: Integer;
  const aBids, aAsks: array of TsgcTraderBookLevel;
  const aMarket: TsgcTraderOKXMarket): Boolean;
begin
  Result := (aSent = 0) or (sgcTraderOKXBookChecksum(aBids, aAsks,
    aMarket) = aSent);
end;

{ WebSocket }

function DoCopyChars(const aText: TsgcTraderJSONScanRange; aDest: PChar;
  aCapacity: Integer): Integer;
begin
  if not aText.Unescape(aDest, aCapacity, Result) then
    Result := 0;
end;

function sgcTraderOKXRoute(const aText: string;
  out aRoute: TsgcTraderOKXRoute): Boolean;
var
  vScan: TsgcTraderJSONScan;
  vKey, vArgKey, vText: TsgcTraderJSONScanRange;
  vFirst, vArgFirst, vOK, vHasEvent, vHasOp, vHasData: Boolean;
begin
  Result := False;
  aRoute := Default (TsgcTraderOKXRoute);
  if aText = 'pong' then
  begin
    aRoute.Kind := omkPong;
    Exit(True);
  end;
  vHasEvent := False;
  vHasOp := False;
  vHasData := False;
  vScan.Init(aText);
  if not vScan.BeginObject then
    Exit;
  vFirst := True;
  repeat
    case vScan.NextMember(vFirst, vKey) of
      jssError:
        Exit;
      jssEnd:
        Break;
    end;
    if vKey.Match('event') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK then
      begin
        vHasEvent := True;
        if vText.Match('login') then
          aRoute.Kind := omkLogin
        else if vText.Match('subscribe') then
          aRoute.Kind := omkSubscribe
        else if vText.Match('unsubscribe') then
          aRoute.Kind := omkUnsubscribe
        else if vText.Match('error') then
          aRoute.Kind := omkError
        else if vText.Match('notice') then
          aRoute.Kind := omkNotice
        else
          aRoute.Kind := omkUnknown;
      end;
    end
    else if vKey.Match('arg') then
    begin
      vOK := vScan.BeginObject;
      if vOK then
      begin
        vArgFirst := True;
        repeat
          case vScan.NextMember(vArgFirst, vArgKey) of
            jssError:
              Exit;
            jssEnd:
              Break;
          end;
          if vArgKey.Match('channel') then
          begin
            if not vScan.ReadString(vText) then
              Exit;
            aRoute.Channel := DoChannelOf(vText);
            aRoute.ChannelLen := DoCopyChars(vText, @aRoute.ChannelChars[0],
              CS_SGCTRADER_OKX_CHANNEL_MAX);
          end
          else if vArgKey.Match('instId') then
          begin
            if not vScan.ReadString(vText) then
              Exit;
            aRoute.InstIdLen := DoCopyChars(vText, @aRoute.InstIdChars[0],
              CS_SGCTRADER_OKX_INSTID_MAX);
          end
          else if not vScan.SkipValue then
            Exit;
        until False;
      end;
    end
    else if vKey.Match('action') then
    begin
      vOK := vScan.ReadString(vText);
      if vOK then
        aRoute.IsSnapshot := vText.Match('snapshot');
    end
    else if vKey.Match('code') then
      vOK := DoReadInt(vScan, aRoute.Code)
    else if vKey.Match('op') then
    begin
      vHasOp := True;
      vOK := vScan.SkipValue;
    end
    else if vKey.Match('data') then
    begin
      vHasData := True;
      vOK := vScan.SkipValue;
    end
    else
      vOK := vScan.SkipValue;
    if not vOK then
      Exit;
  until False;
  if not vScan.Finish then
    Exit;
  if not vHasEvent then
  begin
    if vHasOp then
      aRoute.Kind := omkOpReply
    else if vHasData and (aRoute.ChannelLen > 0) then
      aRoute.Kind := omkPush
    else
      aRoute.Kind := omkUnknown;
  end;
  Result := True;
end;

function sgcTraderOKXParseEventReply(const aText: string;
  out aReply: TsgcTraderOKXEventReply): Boolean;
var
  vRoot, vArg: TJSONValue;
  vObject: TJSONObject;
begin
  Result := False;
  aReply := Default (TsgcTraderOKXEventReply);
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    if not(vRoot is TJSONObject) then
      Exit;
    vObject := TJSONObject(vRoot);
    aReply.Event := DoStrOpt(vObject, 'event', '');
    if aReply.Event = '' then
      Exit;
    DoTryCode(vObject, 'code', aReply.Code);
    aReply.Msg := DoStrOpt(vObject, 'msg', '');
    aReply.ConnId := DoStrOpt(vObject, 'connId', '');
    aReply.Id := DoStrOpt(vObject, 'id', '');
    vArg := vObject.GetValue('arg');
    if vArg is TJSONObject then
    begin
      aReply.Channel := DoStrOpt(TJSONObject(vArg), 'channel', '');
      aReply.InstId := DoStrOpt(TJSONObject(vArg), 'instId', '');
    end;
    aReply.Reason := sgcTraderOKXErrorReason(aReply.Code);
    Result := True;
  finally
    vRoot.Free;
  end;
end;

function DoOrderUpdateOf(aObject: TJSONObject; const aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aUpdate: TsgcTraderOKXOrderUpdate): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vContract: TsgcTraderDecimal;
  vCode: Integer;
begin
  aUpdate := Default (TsgcTraderOKXOrderUpdate);
  aUpdate.InstType := sgcTraderOKXToInstType(DoStrOpt(aObject, 'instType', ''));
  aUpdate.InstId := DoStr(aObject, 'instId');
  Result := DoTryInstrument(aBrokerId, aInstruments, aUpdate.InstType,
    aUpdate.InstId, vInstrument);
  if not Result then
    Exit;
  vContract := DoContractSize(vInstrument);
  aUpdate.Order.Symbol := vInstrument.Symbol.ToString;
  aUpdate.Order.ExchangeOrderId := DoStrOpt(aObject, 'ordId', '');
  aUpdate.Order.ClientOrderId := DoStrOpt(aObject, 'clOrdId', '');
  // ... the order of a triggered algo order carries the algoClOrdId of its
  // ... algo order: one order in the app
  if aUpdate.Order.ClientOrderId = '' then
  begin
    aUpdate.Order.ClientOrderId := DoStrOpt(aObject, 'algoClOrdId', '');
    aUpdate.FromAlgo := aUpdate.Order.ClientOrderId <> '';
  end;
  aUpdate.Order.Side := DoSideOf(DoStrOpt(aObject, 'side', ''));
  aUpdate.UnknownType := not sgcTraderOKXToOrderType
    (DoStrOpt(aObject, 'ordType', ''), aUpdate.Order.OrderType,
    aUpdate.Order.TimeInForce);
  aUpdate.Order.Price := DoDecOpt(aObject, 'px');
  aUpdate.Order.Qty := DoSizeOpt(aObject, 'sz', vContract);
  aUpdate.Order.FilledQty := DoSizeOpt(aObject, 'accFillSz', vContract);
  aUpdate.Order.AvgFillPrice := DoDecLoose(aObject, 'avgPx');
  aUpdate.Order.ReduceOnly := DoStrOpt(aObject, 'reduceOnly', '') = 'true';
  aUpdate.Order.Status := sgcTraderOKXToOrderStatus
    (DoStrOpt(aObject, 'state', ''));
  aUpdate.Order.CreateTime := DoInt64Opt(aObject, 'cTime');
  aUpdate.Order.UpdateTime := DoInt64Opt(aObject, 'uTime');
  if DoTryCode(aObject, 'code', vCode) and (vCode <> 0) then
    aUpdate.Order.RejectReason := DoStrOpt(aObject, 'msg', '');
  aUpdate.Fill.Qty := DoSizeOpt(aObject, 'fillSz', vContract);
  aUpdate.HasFill := aUpdate.Fill.Qty.Sign > 0;
  if aUpdate.HasFill then
  begin
    aUpdate.Fill.TradeId := DoStrOpt(aObject, 'tradeId', '');
    aUpdate.Fill.ExchangeOrderId := aUpdate.Order.ExchangeOrderId;
    aUpdate.Fill.ClientOrderId := aUpdate.Order.ClientOrderId;
    aUpdate.Fill.Symbol := aUpdate.Order.Symbol;
    aUpdate.Fill.Side := aUpdate.Order.Side;
    aUpdate.Fill.Price := DoDecOpt(aObject, 'fillPx');
    aUpdate.Fill.Fee := DoDecLoose(aObject, 'fillFee').Negate;
    aUpdate.Fill.FeeAsset := DoStrOpt(aObject, 'fillFeeCcy', '');
    aUpdate.Fill.IsMaker := DoStrOpt(aObject, 'execType', '') = 'M';
    aUpdate.Fill.Time := DoInt64Opt(aObject, 'fillTime');
  end
  else
    aUpdate.Fill := Default (TsgcTraderFill);
end;

function sgcTraderOKXParseOrders(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aUpdates: TArray<TsgcTraderOKXOrderUpdate>;
  out aSkipped: Integer): Boolean;
var
  vRoot, vItem: TJSONValue;
  vData: TJSONArray;
  vUpdate: TsgcTraderOKXOrderUpdate;
  vCount: Integer;
begin
  Result := False;
  aUpdates := nil;
  aSkipped := 0;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoDataArray(vRoot, 'orders');
      SetLength(aUpdates, vData.Count);
      vCount := 0;
      for vItem in vData do
        if DoOrderUpdateOf(DoObj(vItem, 'order'), aBrokerId, aInstruments,
          vUpdate) then
        begin
          aUpdates[vCount] := vUpdate;
          Inc(vCount);
        end
        else
          Inc(aSkipped);
      SetLength(aUpdates, vCount);
      Result := True;
    except
      on EsgcTraderOKX do
      begin
        aUpdates := nil;
        aSkipped := 0;
      end;
    end;
  finally
    vRoot.Free;
  end;
end;

function DoFillOf(aObject: TJSONObject; const aBrokerId: string;
  aInstruments: TsgcTraderInstruments; out aFill: TsgcTraderFill): Boolean;
var
  vInstrument: TsgcTraderInstrument;
begin
  aFill := Default (TsgcTraderFill);
  Result := DoTryInstrument(aBrokerId, aInstruments,
    sgcTraderOKXToInstType(DoStrOpt(aObject, 'instType', '')),
    DoStr(aObject, 'instId'), vInstrument);
  if not Result then
    Exit;
  aFill.TradeId := DoStr(aObject, 'tradeId');
  aFill.ExchangeOrderId := DoStrOpt(aObject, 'ordId', '');
  aFill.ClientOrderId := DoStrOpt(aObject, 'clOrdId', '');
  aFill.Symbol := vInstrument.Symbol.ToString;
  aFill.Side := DoSideOf(DoStrOpt(aObject, 'side', ''));
  aFill.Price := DoDecOpt(aObject, 'fillPx');
  aFill.Qty := DoSizeOpt(aObject, 'fillSz', DoContractSize(vInstrument));
  aFill.Fee := DoDecLoose(aObject, 'fee').Negate;
  aFill.FeeAsset := DoStrOpt(aObject, 'feeCcy', '');
  aFill.IsMaker := DoStrOpt(aObject, 'execType', '') = 'M';
  aFill.Time := DoInt64Opt(aObject, 'fillTime');
end;

function sgcTraderOKXParseFills(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments; out aFills: TArray<TsgcTraderFill>;
  out aSkipped: Integer): Boolean;
var
  vRoot, vItem: TJSONValue;
  vData: TJSONArray;
  vFill: TsgcTraderFill;
  vCount: Integer;
begin
  Result := False;
  aFills := nil;
  aSkipped := 0;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoDataArray(vRoot, 'fills');
      SetLength(aFills, vData.Count);
      vCount := 0;
      for vItem in vData do
        if DoFillOf(DoObj(vItem, 'fill'), aBrokerId, aInstruments, vFill) then
        begin
          aFills[vCount] := vFill;
          Inc(vCount);
        end
        else
          Inc(aSkipped);
      SetLength(aFills, vCount);
      Result := True;
    except
      on EsgcTraderOKX do
      begin
        aFills := nil;
        aSkipped := 0;
      end;
    end;
  finally
    vRoot.Free;
  end;
end;

function DoAlgoUpdateOf(aObject: TJSONObject; const aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aUpdate: TsgcTraderOKXAlgoUpdate): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vContract, vPx: TsgcTraderDecimal;
  vList: TJSONValue;
  vLeg, vOrdPx: string;
  vMarket: Boolean;
begin
  aUpdate := Default (TsgcTraderOKXAlgoUpdate);
  aUpdate.InstId := DoStr(aObject, 'instId');
  Result := DoTryInstrument(aBrokerId, aInstruments,
    sgcTraderOKXToInstType(DoStrOpt(aObject, 'instType', '')), aUpdate.InstId,
    vInstrument);
  if not Result then
    Exit;
  vContract := DoContractSize(vInstrument);
  aUpdate.Order.Symbol := vInstrument.Symbol.ToString;
  aUpdate.Order.ExchangeOrderId := DoStrOpt(aObject, 'algoId', '');
  aUpdate.Order.ClientOrderId := DoStrOpt(aObject, 'algoClOrdId', '');
  aUpdate.Order.Side := DoSideOf(DoStrOpt(aObject, 'side', ''));
  aUpdate.Order.TimeInForce := ttfGTC;
  vLeg := 'sl';
  aUpdate.Order.StopPrice := DoDecLoose(aObject, 'slTriggerPx');
  if aUpdate.Order.StopPrice.Sign <= 0 then
  begin
    vLeg := 'tp';
    aUpdate.Order.StopPrice := DoDecLoose(aObject, 'tpTriggerPx');
  end;
  vOrdPx := DoStrOpt(aObject, vLeg + 'OrdPx', '');
  vMarket := vOrdPx = '-1';
  if not vMarket and TsgcTraderDecimal.TryParse(vOrdPx, vPx) then
    aUpdate.Order.Price := vPx;
  if vLeg = 'sl' then
  begin
    if vMarket then
      aUpdate.Order.OrderType := totStopMarket
    else
      aUpdate.Order.OrderType := totStopLimit;
  end
  else if vMarket then
    aUpdate.Order.OrderType := totTakeProfitMarket
  else
    aUpdate.Order.OrderType := totTakeProfitLimit;
  aUpdate.UnknownType := (DoStrOpt(aObject, 'ordType', '') <> 'conditional') or
    (aUpdate.Order.StopPrice.Sign <= 0) or
    (not vMarket and (aUpdate.Order.Price.Sign <= 0)) or
    (DoStrOpt(aObject, 'tgtCcy', '') = 'quote_ccy');
  aUpdate.Order.Qty := DoSizeOpt(aObject, 'sz', vContract);
  aUpdate.Order.ReduceOnly := DoStrOpt(aObject, 'reduceOnly', '') = 'true';
  aUpdate.Order.CreateTime := DoInt64Opt(aObject, 'cTime');
  aUpdate.Order.UpdateTime := DoInt64Opt(aObject, 'uTime');
  aUpdate.State := DoStrOpt(aObject, 'state', '');
  if aUpdate.State = 'live' then
    aUpdate.Order.Status := tosNew
  else if (aUpdate.State = 'effective') or
    (aUpdate.State = 'partially_effective') then
  begin
    aUpdate.Order.Status := tosNew;
    aUpdate.Triggered := True;
    aUpdate.ChildOrdId := DoStrOpt(aObject, 'ordId', '');
    vList := aObject.GetValue('ordIdList');
    if (aUpdate.ChildOrdId = '') and (vList is TJSONArray) and
      (TJSONArray(vList).Count > 0) then
      aUpdate.ChildOrdId := TJSONArray(vList).Items[0].Value;
  end
  else if aUpdate.State = 'canceled' then
    aUpdate.Order.Status := tosCanceled
  else if (aUpdate.State = 'order_failed') or
    (aUpdate.State = 'partially_failed') then
  begin
    aUpdate.Order.Status := tosRejected;
    aUpdate.Order.RejectReason := 'OKX algo order failed, failCode ' +
      DoStrOpt(aObject, 'failCode', '');
  end
  else
    aUpdate.Order.Status := tosUnknown;
end;

function sgcTraderOKXParseAlgoOrders(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aUpdates: TArray<TsgcTraderOKXAlgoUpdate>; out aSkipped: Integer)
  : Boolean;
var
  vRoot, vItem: TJSONValue;
  vData: TJSONArray;
  vUpdate: TsgcTraderOKXAlgoUpdate;
  vCount: Integer;
begin
  Result := False;
  aUpdates := nil;
  aSkipped := 0;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoDataArray(vRoot, 'algo orders');
      SetLength(aUpdates, vData.Count);
      vCount := 0;
      for vItem in vData do
        if DoAlgoUpdateOf(DoObj(vItem, 'algo order'), aBrokerId, aInstruments,
          vUpdate) then
        begin
          aUpdates[vCount] := vUpdate;
          Inc(vCount);
        end
        else
          Inc(aSkipped);
      SetLength(aUpdates, vCount);
      Result := True;
    except
      on EsgcTraderOKX do
      begin
        aUpdates := nil;
        aSkipped := 0;
      end;
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderOKXParseAlgoAck(const aBody: string;
  out aAck: TsgcTraderOKXOrderAck; out aError: TsgcTraderOKXError): Boolean;
var
  vRoot, vData: TJSONValue;
  vItem: TJSONObject;
begin
  aAck := Default (TsgcTraderOKXOrderAck);
  vRoot := DoParseRoot(aBody, 'algo order');
  try
    vData := DoObj(vRoot, 'algo order').GetValue('data');
    if (vData is TJSONArray) and (TJSONArray(vData).Count > 0) then
    begin
      vItem := DoObj(TJSONArray(vData).Items[0], 'algo order');
      aAck.OrdId := DoStrOpt(vItem, 'algoId', '');
      aAck.ClOrdId := DoStrOpt(vItem, 'algoClOrdId', '');
    end;
  finally
    vRoot.Free;
  end;
  Result := not sgcTraderOKXParseError(aBody, aError) and (aAck.OrdId <> '');
end;

function DoPositionOf(aObject: TJSONObject; const aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aPosition: TsgcTraderOKXPosition): Boolean;
var
  vInstrument: TsgcTraderInstrument;
  vInstType: TsgcTraderOKXInstType;
  vQty: TsgcTraderDecimal;
begin
  aPosition := Default (TsgcTraderOKXPosition);
  vInstType := sgcTraderOKXToInstType(DoStrOpt(aObject, 'instType', ''));
  aPosition.InstId := DoStr(aObject, 'instId');
  Result := (vInstType = oitSwap) and DoTryInstrument(aBrokerId, aInstruments,
    vInstType, aPosition.InstId, vInstrument);
  if not Result then
    Exit;
  aPosition.PosSide := DoStrOpt(aObject, 'posSide', 'net');
  aPosition.Contracts := DoDecOpt(aObject, 'pos');
  if not DoMul(aPosition.Contracts, DoContractSize(vInstrument), vQty) then
    raise EsgcTraderOKX.Create('"pos": size out of range');
  if aPosition.PosSide = 'short' then
    vQty := vQty.Abs.Negate;
  aPosition.Position.Symbol := vInstrument.Symbol.ToString;
  aPosition.Position.Qty := vQty;
  aPosition.Position.EntryPrice := DoDecLoose(aObject, 'avgPx');
  aPosition.Position.MarkPrice := DoDecLoose(aObject, 'markPx');
  aPosition.Position.LiquidationPrice := DoDecLoose(aObject, 'liqPx');
  aPosition.Position.UnrealizedPnL := DoDoubleOpt(aObject, 'upl');
  aPosition.Position.Leverage := Trunc(DoDoubleOpt(aObject, 'lever'));
  if DoStrOpt(aObject, 'mgnMode', '') = 'isolated' then
  begin
    aPosition.Position.MarginMode := tmmIsolated;
    aPosition.Position.Margin := DoDoubleOpt(aObject, 'margin');
  end
  else
  begin
    aPosition.Position.MarginMode := tmmCross;
    aPosition.Position.Margin := DoDoubleOpt(aObject, 'imr');
  end;
  aPosition.Position.UpdateTime := DoInt64Opt(aObject, 'uTime');
end;

function sgcTraderOKXParsePositions(const aText, aBrokerId: string;
  aInstruments: TsgcTraderInstruments;
  out aPositions: TArray<TsgcTraderOKXPosition>; out aSkipped: Integer)
  : Boolean;
var
  vRoot, vItem: TJSONValue;
  vData: TJSONArray;
  vPosition: TsgcTraderOKXPosition;
  vCount: Integer;
begin
  Result := False;
  aPositions := nil;
  aSkipped := 0;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoDataArray(vRoot, 'positions');
      SetLength(aPositions, vData.Count);
      vCount := 0;
      for vItem in vData do
        if DoPositionOf(DoObj(vItem, 'position'), aBrokerId, aInstruments,
          vPosition) then
        begin
          aPositions[vCount] := vPosition;
          Inc(vCount);
        end
        else
          Inc(aSkipped);
      SetLength(aPositions, vCount);
      Result := True;
    except
      on EsgcTraderOKX do
      begin
        aPositions := nil;
        aSkipped := 0;
      end;
    end;
  finally
    vRoot.Free;
  end;
end;

function sgcTraderOKXParseAccount(const aText: string;
  out aBalances: TArray<TsgcTraderBalance>; out aTime: Int64): Boolean;
var
  vRoot, vItem, vDetails, vDetail: TJSONValue;
  vData: TJSONArray;
  vObject: TJSONObject;
  vBalance: TsgcTraderBalance;
  vCount: Integer;
begin
  Result := False;
  aBalances := nil;
  aTime := 0;
  vRoot := TJSONValue.ParseJSONValue(aText, True);
  if vRoot = nil then
    Exit;
  try
    try
      vData := DoDataArray(vRoot, 'account');
      vCount := 0;
      for vItem in vData do
      begin
        vObject := DoObj(vItem, 'account');
        aTime := DoInt64Opt(vObject, 'uTime');
        vDetails := vObject.GetValue('details');
        if not(vDetails is TJSONArray) then
          Continue;
        for vDetail in TJSONArray(vDetails) do
        begin
          vObject := DoObj(vDetail, 'details');
          vBalance := Default (TsgcTraderBalance);
          vBalance.Asset := DoStr(vObject, 'ccy');
          vBalance.Free := DoDecLoose(vObject, 'availBal');
          vBalance.Locked := DoDecLoose(vObject, 'frozenBal');
          if vBalance.Free.IsZero and vBalance.Locked.IsZero then
            Continue;
          if vCount >= Length(aBalances) then
            SetLength(aBalances, vCount * 2 + 8);
          aBalances[vCount] := vBalance;
          Inc(vCount);
        end;
      end;
      SetLength(aBalances, vCount);
      Result := True;
    except
      on EsgcTraderOKX do
      begin
        aBalances := nil;
        aTime := 0;
      end;
    end;
  finally
    vRoot.Free;
  end;
end;

initialization

DoInitCrcTable;

end.
