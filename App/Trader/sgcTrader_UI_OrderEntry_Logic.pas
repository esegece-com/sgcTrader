{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_OrderEntry_Logic;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.StrUtils, System.Math,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Instruments;

const
  { used when the instrument carries no fee (the paper broker defaults) }
  CS_OE_SPOT_FEE = 0.001;
  CS_OE_PERP_MAKER_FEE = 0.0002;
  CS_OE_PERP_TAKER_FEE = 0.0005;
  { maintenance margin rate of the liquidation estimate (paper default) }
  CS_OE_MMR = 0.005;
  { leverage shown until the broker reports one (paper default) }
  CS_OE_DEFAULT_LEVERAGE = 10;
  { upper leverage when the instrument does not tell }
  CS_OE_MAX_LEVERAGE = 125;
  CS_OE_PRESETS: array [0 .. 3] of Integer = (25, 50, 75, 100);
  CS_OE_TYPE_CAPTION: array [TsgcTraderOrderType] of string = ('Market',
    'Limit', 'Stop', 'Stop limit', 'Take profit', 'TP limit');
  CS_OE_SIDE_CAPTION: array [TsgcTraderSide] of string = ('Buy', 'Sell');
  CS_OE_TIF_CAPTION: array [TsgcTraderTimeInForce] of string = ('GTC', 'IOC',
    'FOK', 'Post only');

type
  TsgcTraderOrderEntryTypes = set of TsgcTraderOrderType;

  { what the limit price follows until the user edits it }
  TsgcTraderOrderEntryFollow = (tofNone, tofBid, tofMid, tofAsk);

  { one line of the preview: caption left, value right }
  TsgcTraderOrderEntryRow = record
    Caption: string;
    Value: string;
  end;

  TsgcTraderOrderEntryRows = TArray<TsgcTraderOrderEntryRow>;

  { the cost preview: Double, display only, except the exact fee rate and
    fee (Rate, FeeExact: FeeExact is zero when the notional overflows) }
  TsgcTraderOrderEntryPreview = record
    Notional: Double;
    Maker: Boolean;
    FeeRate: Double;
    Fee: Double;
    Rate: TsgcTraderDecimal;
    FeeExact: TsgcTraderDecimal;
    { the rate is the public default of the market, not the account rate }
    FeesDefault: Boolean;
    Margin: Double;
    { 0: none (spot, or a long at 1x) }
    Liquidation: Double;
    Valid: Boolean;
    Reason: string;
  end;

  { pure order ticket logic: exact decimals for what goes to the wire (price,
    stop and quantity), Double only for the preview }
  { a ticket prefilled from the chart (PrefillOrder): the side, the type,
    the snapped limit and stop prices (zero when the type has none); the
    price no longer follows the book }
  TsgcTraderOrderEntryPrefill = record
    Valid: Boolean;
    Side: TsgcTraderSide;
    OrderType: TsgcTraderOrderType;
    LimitPrice: TsgcTraderDecimal;
    StopPrice: TsgcTraderDecimal;
    Follow: TsgcTraderOrderEntryFollow;
  end;

  TsgcTraderOrderEntryLogic = class
  private
    class function DoNorm(const aValue: TsgcTraderDecimal)
      : TsgcTraderDecimal; static;
    class function DoFits(const aInstrument: TsgcTraderInstrument; aLots: Int64;
      const aBudget, aPrice: TsgcTraderDecimal; aLeverage: Integer;
      aFeeRate: Double): Boolean; static;
  public
    { user input: '.' or ',' as the separator, spaces trimmed }
    class function TryParseInput(const S: string; out aValue: TsgcTraderDecimal)
      : Boolean; static;
    { decimals of a tick or lot step (8 for a zero step) }
    class function StepDecimals(const aStep: TsgcTraderDecimal)
      : Integer; static;
    class function FormatValue(const aValue, aStep: TsgcTraderDecimal)
      : string; static;
    class function FormatDouble(aValue: Double; aDecimals: Integer)
      : string; static;
    { nearest tick }
    class function SnapPrice(const aInstrument: TsgcTraderInstrument;
      const aPrice: TsgcTraderDecimal): TsgcTraderDecimal; static;
    { the snapped price moved by aSteps ticks, never below one tick }
    class function StepPrice(const aInstrument: TsgcTraderInstrument;
      const aPrice: TsgcTraderDecimal; aSteps: Integer)
      : TsgcTraderDecimal; static;
    { lot step, always rounded down }
    class function SnapQty(const aInstrument: TsgcTraderInstrument;
      const aQty: TsgcTraderDecimal): TsgcTraderDecimal; static;
    { aPrice * aQty, exact; False on overflow }
    class function TryNotional(const aPrice, aQty: TsgcTraderDecimal;
      out aNotional: TsgcTraderDecimal): Boolean; static;
    { aValue * aPercent / 100, exact }
    class function Percent(const aValue: TsgcTraderDecimal; aPercent: Integer)
      : TsgcTraderDecimal; static;
    { the largest lot multiple whose cost, notional / leverage plus the fee
      reserve notional * aFeeRate, fits aBudget; the notional never exceeds
      aBudget * leverage (exact check) }
    class function QtyForBudget(const aInstrument: TsgcTraderInstrument;
      const aBudget, aPrice: TsgcTraderDecimal; aLeverage: Integer;
      aFeeRate: Double): TsgcTraderDecimal; static;
    { a quote amount to a base quantity, rounded down to the lot step }
    class function QtyFromQuote(const aInstrument: TsgcTraderInstrument;
      const aQuote, aPrice: TsgcTraderDecimal): TsgcTraderDecimal; static;
    { aPercent of aAvailable: the base balance for a spot sell, else the quote
      (settle) balance spent at aPrice with aLeverage (1 for spot) and the
      taker fee reserve }
    class function PresetQty(const aInstrument: TsgcTraderInstrument;
      aSide: TsgcTraderSide; aPercent: Integer;
      const aAvailable, aPrice: TsgcTraderDecimal; aLeverage: Integer)
      : TsgcTraderDecimal; static;
    { the exact instrument rate (MakerFeeRate or TakerFeeRate), else the paper
      default of its market kind; aDefault: FeesDefault, True for the paper
      default }
    class function ExactFeeRate(const aInstrument: TsgcTraderInstrument;
      aMaker: Boolean; out aDefault: Boolean): TsgcTraderDecimal; static;
    { ExactFeeRate as a Double }
    class function FeeRate(const aInstrument: TsgcTraderInstrument;
      aMaker: Boolean): Double; static;
    { "0.02%", exact, "(default)" appended for a default rate }
    class function FeeRateText(const aRate: TsgcTraderDecimal;
      aDefault: Boolean): string; static;
    { isolated margin, as the paper broker: long entry * (lev - 1) / (lev *
      (1 - mmr)), short entry * (lev + 1) / (lev * (1 + mmr)); 0 for none }
    class function LiquidationPrice(aSide: TsgcTraderSide; aEntry: Double;
      aLeverage: Integer; aMmr: Double): Double; static;
    { aPrice: the limit price, or the reference price of a market order }
    class function Preview(const aInstrument: TsgcTraderInstrument;
      aSide: TsgcTraderSide; aOrderType: TsgcTraderOrderType;
      aPostOnly: Boolean; const aPrice, aQty: TsgcTraderDecimal;
      aLeverage: Integer; aMmr: Double): TsgcTraderOrderEntryPreview; static;
    { market and limit for the venue adapters, every type for the paper
      broker (its matching engine runs the stops) }
    class function OrderTypes(aAllTypes: Boolean)
      : TsgcTraderOrderEntryTypes; static;
    { the kind an order of these settings is sent as (BuildOrder, then
      sgcTraderOrderKindOf): a post only limit is the limit maker }
    class function OrderKind(aOrderType: TsgcTraderOrderType;
      aTimeInForce: TsgcTraderTimeInForce; aPostOnly: Boolean)
      : TsgcTraderOrderKind; static;
    { aKinds empty: not reported, every kind passes }
    class function KindAllowed(const aKinds: TsgcTraderOrderKinds;
      aKind: TsgcTraderOrderKind): Boolean; static;
    { the types shown: OrderTypes(aAllTypes) while the instrument reports no
      kinds, else the types whose kind it lists }
    class function SupportedTypes(const aKinds: TsgcTraderOrderKinds;
      aAllTypes: Boolean): TsgcTraderOrderEntryTypes; static;
    { a time in force option of aOrderType the instrument accepts }
    class function TifAllowed(const aKinds: TsgcTraderOrderKinds;
      aOrderType: TsgcTraderOrderType; aTimeInForce: TsgcTraderTimeInForce)
      : Boolean; static;
    { the post only option of a limit order (the limit maker kind) }
    class function PostOnlyAllowed(const aKinds: TsgcTraderOrderKinds)
      : Boolean; static;
    { aOrderType when shown, else limit, else the first type shown (market
      when none) }
    class function FallbackType(const aTypes: TsgcTraderOrderEntryTypes;
      aOrderType: TsgcTraderOrderType): TsgcTraderOrderType; static;
    class function HasLimitPrice(aOrderType: TsgcTraderOrderType)
      : Boolean; static;
    class function HasStopPrice(aOrderType: TsgcTraderOrderType)
      : Boolean; static;
    { the ticket of an order asked on the chart: invalid for a price that
      is not positive, a market order or a type whose kind the instrument
      does not list (an empty OrderKinds lists every kind) }
    class function Prefill(const aInstrument: TsgcTraderInstrument;
      aSide: TsgcTraderSide; aOrderType: TsgcTraderOrderType;
      const aPrice: TsgcTraderDecimal): TsgcTraderOrderEntryPrefill; static;
    class function BuildOrder(const aSymbol: string; aSide: TsgcTraderSide;
      aOrderType: TsgcTraderOrderType; aTimeInForce: TsgcTraderTimeInForce;
      aPostOnly, aReduceOnly: Boolean; const aPrice, aStopPrice,
      aQty: TsgcTraderDecimal): TsgcTraderOrder; static;
    { "Buy 0.01000 BTC/USDT limit 50000.00 GTC" }
    class function Summary(const aOrder: TsgcTraderOrder;
      const aInstrument: TsgcTraderInstrument): string; static;
    { the editors' settings: '.' as the decimal separator whatever the
      locale, no thousand separator, so a typed ',' reads as a decimal }
    class function EditorFormatSettings: TFormatSettings; static;
    { an editor value back to an exact decimal at its precision (negative
      gives zero), never through the locale }
    class function EditorValue(aValue: Double; aDecimals: Integer)
      : TsgcTraderDecimal; static;
    { a buy follows the best bid, a sell the best ask }
    class function SideFollow(aSide: TsgcTraderSide)
      : TsgcTraderOrderEntryFollow; static;
    { the followed price: bid, ask or the mid snapped to the tick (the other
      side when one is missing); zero for tofNone or no book }
    class function FollowPrice(const aInstrument: TsgcTraderInstrument;
      aFollow: TsgcTraderOrderEntryFollow; const aBid, aAsk: TsgcTraderDecimal)
      : TsgcTraderDecimal; static;
    { the average fill of aQty walking aLevels (asks for a buy, bids for a
      sell) from the best, snapped to the tick; the best level for a zero
      quantity, the whole depth when aQty is deeper; zero without levels }
    class function EstimateFill(const aInstrument: TsgcTraderInstrument;
      const aLevels: array of TsgcTraderBookLevel;
      const aQty: TsgcTraderDecimal): TsgcTraderDecimal; static;
    { the preview as caption / value rows, every number with a '.' }
    class function PreviewRows(const aInstrument: TsgcTraderInstrument;
      const aPreview: TsgcTraderOrderEntryPreview;
      const aAvailable: TsgcTraderDecimal; const aAvailableAsset: string;
      const aQty: TsgcTraderDecimal; aShowQty: Boolean)
      : TsgcTraderOrderEntryRows; static;
    { the free balance at the precision of its asset: the base asset at the
      lot step, any other (quote, settle) at the price tick; floored so it
      never shows more than is free, with a '.' and no grouping }
    class function AvailableText(const aInstrument: TsgcTraderInstrument;
      const aAvailable: TsgcTraderDecimal; const aAsset: string)
      : string; static;
    { the order type that takes a price picked on the book: a type with a
      limit price keeps it, a stop or take profit market becomes its limit
      twin, any other order a limit }
    class function PickedOrderType(aOrderType: TsgcTraderOrderType)
      : TsgcTraderOrderType; static;
    { the limit price of Buy at ask and Sell at bid: the best ask for a buy,
      the best bid for a sell; zero without that side of the book }
    class function AtBestPrice(aSide: TsgcTraderSide;
      const aBid, aAsk: TsgcTraderDecimal): TsgcTraderDecimal; static;
    { why Buy at ask or Sell at bid sends no order (no side of the book, no
      quantity); empty when the order can go to the send path }
    class function AtBestRefusal(aSide: TsgcTraderSide;
      const aPrice, aQty: TsgcTraderDecimal): string; static;
    { why Flatten position sends no order on aInstrument: a spot symbol has
      no position; empty for a linear perpetual }
    class function FlattenRefusal(const aInstrument: TsgcTraderInstrument)
      : string; static;
  end;

  { the free balance of aAsset in aBalances, zero when absent; a linear
    perpetual (aPerp) first takes the futures margin balance aAsset +
    CS_SGCTRADER_FUTURES_BALANCE_SUFFIX (KuCoin keeps its futures account
    apart) and falls back to aAsset }
function sgcTraderOrderEntryAvailable(const aBalances
  : TArray<TsgcTraderBalance>; const aAsset: string; aPerp: Boolean)
  : TsgcTraderDecimal;

implementation

class function TsgcTraderOrderEntryLogic.DoNorm(const aValue: TsgcTraderDecimal)
  : TsgcTraderDecimal;
var
  vMantissa: Int64;
  vScale: Integer;
begin
  vMantissa := aValue.Mantissa;
  vScale := aValue.Scale;
  while (vScale > 0) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(vScale);
  end;
  if vMantissa = 0 then
    vScale := 0;
  Result := TsgcTraderDecimal.Create(vMantissa, vScale);
end;

class function TsgcTraderOrderEntryLogic.TryParseInput(const S: string;
  out aValue: TsgcTraderDecimal): Boolean;
begin
  Result := TsgcTraderDecimal.TryParse(StringReplace(Trim(S), ',', '.',
    []), aValue);
end;

class function TsgcTraderOrderEntryLogic.StepDecimals
  (const aStep: TsgcTraderDecimal): Integer;
begin
  if aStep.Sign <= 0 then
    Result := 8
  else
    Result := DoNorm(aStep).Scale;
end;

class function TsgcTraderOrderEntryLogic.FormatValue(const aValue,
  aStep: TsgcTraderDecimal): string;
begin
  Result := aValue.ToStringScale(StepDecimals(aStep));
end;

class function TsgcTraderOrderEntryLogic.FormatDouble(aValue: Double;
  aDecimals: Integer): string;
begin
  Result := FloatToStrF(aValue, ffFixed, 18, aDecimals,
    TFormatSettings.Invariant);
end;

class function TsgcTraderOrderEntryLogic.SnapPrice(const aInstrument
  : TsgcTraderInstrument; const aPrice: TsgcTraderDecimal): TsgcTraderDecimal;
begin
  Result := TsgcTraderInstruments.PriceToPrecision(aInstrument, aPrice,
    trmNearest);
end;

class function TsgcTraderOrderEntryLogic.StepPrice(const aInstrument
  : TsgcTraderInstrument; const aPrice: TsgcTraderDecimal; aSteps: Integer)
  : TsgcTraderDecimal;
begin
  Result := SnapPrice(aInstrument, aPrice);
  if aInstrument.PriceTick.Sign <= 0 then
    Exit;
  Result := Result.Add(aInstrument.PriceTick.MulInt(aSteps));
  if Result.Sign <= 0 then
    Result := aInstrument.PriceTick;
end;

class function TsgcTraderOrderEntryLogic.SnapQty(const aInstrument
  : TsgcTraderInstrument; const aQty: TsgcTraderDecimal): TsgcTraderDecimal;
begin
  Result := TsgcTraderInstruments.QtyToPrecision(aInstrument, aQty);
  if Result.Sign < 0 then
    Result := TsgcTraderDecimal.Zero;
end;

class function TsgcTraderOrderEntryLogic.TryNotional(const aPrice,
  aQty: TsgcTraderDecimal; out aNotional: TsgcTraderDecimal): Boolean;
var
  vA, vB: TsgcTraderDecimal;
  vMantissa: Int64;
  vScale: Integer;
begin
  aNotional := TsgcTraderDecimal.Zero;
  vA := DoNorm(aPrice);
  vB := DoNorm(aQty);
  if (vA.Mantissa = 0) or (vB.Mantissa = 0) then
    Exit(True);
  Result := False;
  if System.Abs(vA.Mantissa) > High(Int64) div System.Abs(vB.Mantissa) then
    Exit;
  vMantissa := vA.Mantissa * vB.Mantissa;
  vScale := vA.Scale + vB.Scale;
  while (vScale > 18) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(vScale);
  end;
  if vScale > 18 then
    Exit;
  aNotional := DoNorm(TsgcTraderDecimal.Create(vMantissa, vScale));
  Result := True;
end;

class function TsgcTraderOrderEntryLogic.Percent(const aValue
  : TsgcTraderDecimal; aPercent: Integer): TsgcTraderDecimal;
begin
  if aPercent >= 100 then
    Result := aValue
  else if (aPercent <= 0) or not TryNotional(aValue,
    TsgcTraderDecimal.Create(aPercent, 2), Result) then
    Result := TsgcTraderDecimal.Zero;
end;

class function TsgcTraderOrderEntryLogic.DoFits(const aInstrument
  : TsgcTraderInstrument; aLots: Int64;
  const aBudget, aPrice: TsgcTraderDecimal; aLeverage: Integer;
  aFeeRate: Double): Boolean;
var
  vQty, vNotional, vLimit: TsgcTraderDecimal;
begin
  Result := False;
  if aLots <= 0 then
    Exit(True);
  vQty := TsgcTraderDecimal.FromTicks(aLots, aInstrument.LotStep);
  if (aInstrument.MaxQty.Sign > 0) and (vQty > aInstrument.MaxQty) then
    Exit;
  if not TryNotional(aPrice, vQty, vNotional) then
    Exit;
  // exact: the notional never exceeds the budget times the leverage
  if not TryNotional(aBudget, TsgcTraderDecimal.Create(aLeverage, 0), vLimit)
  then
    Exit;
  if vNotional > vLimit then
    Exit;
  // the fee reserve (estimate); without a fee the exact check is the rule
  if aFeeRate > 0 then
    Result := vNotional.ToDouble * (1 / aLeverage + aFeeRate) <=
      aBudget.ToDouble
  else
    Result := True;
end;

class function TsgcTraderOrderEntryLogic.QtyForBudget(const aInstrument
  : TsgcTraderInstrument; const aBudget, aPrice: TsgcTraderDecimal;
  aLeverage: Integer; aFeeRate: Double): TsgcTraderDecimal;
var
  vEstimate: Double;
  vLots: Int64;
  i: Integer;
begin
  Result := TsgcTraderDecimal.Zero;
  if (aBudget.Sign <= 0) or (aPrice.Sign <= 0) or (aInstrument.LotStep.Sign <= 0)
  then
    Exit;
  aLeverage := Max(1, aLeverage);
  aFeeRate := Max(0, aFeeRate);
  vEstimate := aBudget.ToDouble / (aPrice.ToDouble * (1 / aLeverage + aFeeRate)
    * aInstrument.LotStep.ToDouble);
  if vEstimate > 1E15 then
    vEstimate := 1E15;
  vLots := Trunc(vEstimate);
  i := 0;
  while (vLots > 0) and (i < 1000) and not DoFits(aInstrument, vLots, aBudget,
    aPrice, aLeverage, aFeeRate) do
  begin
    Dec(vLots);
    Inc(i);
  end;
  i := 0;
  while (i < 1000) and DoFits(aInstrument, vLots + 1, aBudget, aPrice,
    aLeverage, aFeeRate) do
  begin
    Inc(vLots);
    Inc(i);
  end;
  if (vLots > 0) and DoFits(aInstrument, vLots, aBudget, aPrice, aLeverage,
    aFeeRate) then
    Result := TsgcTraderDecimal.FromTicks(vLots, aInstrument.LotStep);
end;

class function TsgcTraderOrderEntryLogic.QtyFromQuote(const aInstrument
  : TsgcTraderInstrument; const aQuote, aPrice: TsgcTraderDecimal)
  : TsgcTraderDecimal;
begin
  Result := QtyForBudget(aInstrument, aQuote, aPrice, 1, 0);
end;

class function TsgcTraderOrderEntryLogic.PresetQty(const aInstrument
  : TsgcTraderInstrument; aSide: TsgcTraderSide; aPercent: Integer;
  const aAvailable, aPrice: TsgcTraderDecimal; aLeverage: Integer)
  : TsgcTraderDecimal;
var
  vBudget: TsgcTraderDecimal;
begin
  vBudget := Percent(aAvailable, aPercent);
  if (aInstrument.Kind = tmkSpot) and (aSide = tsSell) then
  begin
    Result := SnapQty(aInstrument, vBudget);
    if (aInstrument.MaxQty.Sign > 0) and (Result > aInstrument.MaxQty) then
      Result := SnapQty(aInstrument, aInstrument.MaxQty);
  end
  else if aInstrument.Kind = tmkSpot then
    Result := QtyForBudget(aInstrument, vBudget, aPrice, 1,
      FeeRate(aInstrument, False))
  else
    Result := QtyForBudget(aInstrument, vBudget, aPrice, aLeverage,
      FeeRate(aInstrument, False));
end;

class function TsgcTraderOrderEntryLogic.ExactFeeRate(const aInstrument
  : TsgcTraderInstrument; aMaker: Boolean; out aDefault: Boolean)
  : TsgcTraderDecimal;
begin
  if not aInstrument.MakerFeeRate.IsZero or not aInstrument.TakerFeeRate.IsZero
  then
  begin
    aDefault := aInstrument.FeesDefault;
    if aMaker then
      Result := aInstrument.MakerFeeRate
    else
      Result := aInstrument.TakerFeeRate;
  end
  else
  begin
    // the paper defaults: CS_OE_SPOT_FEE, CS_OE_PERP_MAKER_FEE and
    // CS_OE_PERP_TAKER_FEE as exact decimals
    aDefault := True;
    if aInstrument.Kind = tmkSpot then
      Result := TsgcTraderDecimal.Create(1, 3)
    else if aMaker then
      Result := TsgcTraderDecimal.Create(2, 4)
    else
      Result := TsgcTraderDecimal.Create(5, 4);
  end;
end;

class function TsgcTraderOrderEntryLogic.FeeRate(const aInstrument
  : TsgcTraderInstrument; aMaker: Boolean): Double;
var
  vDefault: Boolean;
begin
  Result := ExactFeeRate(aInstrument, aMaker, vDefault).ToDouble;
end;

class function TsgcTraderOrderEntryLogic.FeeRateText
  (const aRate: TsgcTraderDecimal; aDefault: Boolean): string;
begin
  Result := DoNorm(aRate.MulInt(100)).ToString + '%';
  if aDefault then
    Result := Result + ' (default)';
end;

class function TsgcTraderOrderEntryLogic.LiquidationPrice(aSide: TsgcTraderSide;
  aEntry: Double; aLeverage: Integer; aMmr: Double): Double;
begin
  Result := 0;
  if (aEntry <= 0) or (aLeverage < 1) then
    Exit;
  if aSide = tsBuy then
  begin
    if (aLeverage > 1) and (aMmr < 1) then
      Result := aEntry * (aLeverage - 1) / (aLeverage * (1 - aMmr));
  end
  else
    Result := aEntry * (aLeverage + 1) / (aLeverage * (1 + aMmr));
end;

class function TsgcTraderOrderEntryLogic.Preview(const aInstrument
  : TsgcTraderInstrument; aSide: TsgcTraderSide;
  aOrderType: TsgcTraderOrderType; aPostOnly: Boolean;
  const aPrice, aQty: TsgcTraderDecimal; aLeverage: Integer; aMmr: Double)
  : TsgcTraderOrderEntryPreview;
var
  vNotional, vFee: TsgcTraderDecimal;
begin
  Result := Default (TsgcTraderOrderEntryPreview);
  // maker for a post only limit, taker for every other order
  Result.Maker := aPostOnly and (aOrderType = totLimit);
  Result.Rate := ExactFeeRate(aInstrument, Result.Maker, Result.FeesDefault);
  Result.FeeRate := Result.Rate.ToDouble;
  if (aPrice.Sign <= 0) or (aQty.Sign <= 0) then
  begin
    Result.Reason := 'Enter a price and a quantity';
    Exit;
  end;
  if TryNotional(aPrice, aQty, vNotional) then
  begin
    Result.Notional := vNotional.ToDouble;
    if TryNotional(vNotional, Result.Rate, vFee) then
      Result.FeeExact := DoNorm(vFee);
  end
  else
    Result.Notional := aPrice.ToDouble * aQty.ToDouble;
  if Result.FeeExact.IsZero then
    Result.Fee := Result.Notional * Result.FeeRate
  else
    Result.Fee := Result.FeeExact.ToDouble;
  if aInstrument.Kind = tmkLinearPerp then
  begin
    aLeverage := Max(1, aLeverage);
    Result.Margin := Result.Notional / aLeverage;
    Result.Liquidation := LiquidationPrice(aSide, aPrice.ToDouble,
      aLeverage, aMmr);
  end;
  Result.Valid := TsgcTraderInstruments.Validate(aInstrument, aPrice, aQty,
    Result.Reason);
end;

class function TsgcTraderOrderEntryLogic.OrderTypes(aAllTypes: Boolean)
  : TsgcTraderOrderEntryTypes;
begin
  if aAllTypes then
    Result := [totMarket, totLimit, totStopMarket, totStopLimit,
      totTakeProfitMarket, totTakeProfitLimit]
  else
    Result := [totMarket, totLimit];
end;

class function TsgcTraderOrderEntryLogic.OrderKind
  (aOrderType: TsgcTraderOrderType; aTimeInForce: TsgcTraderTimeInForce;
  aPostOnly: Boolean): TsgcTraderOrderKind;
begin
  Result := sgcTraderOrderKindOf(BuildOrder('', tsBuy, aOrderType, aTimeInForce,
    aPostOnly, False, TsgcTraderDecimal.Zero, TsgcTraderDecimal.Zero,
    TsgcTraderDecimal.Zero));
end;

class function TsgcTraderOrderEntryLogic.KindAllowed(const aKinds
  : TsgcTraderOrderKinds; aKind: TsgcTraderOrderKind): Boolean;
begin
  Result := (aKinds = []) or (aKind in aKinds);
end;

class function TsgcTraderOrderEntryLogic.SupportedTypes
  (const aKinds: TsgcTraderOrderKinds; aAllTypes: Boolean)
  : TsgcTraderOrderEntryTypes;
var
  vType: TsgcTraderOrderType;
begin
  if aKinds = [] then
    Exit(OrderTypes(aAllTypes));
  Result := [];
  for vType := Low(TsgcTraderOrderType) to High(TsgcTraderOrderType) do
    if OrderKind(vType, ttfGTC, False) in aKinds then
      Include(Result, vType);
end;

class function TsgcTraderOrderEntryLogic.TifAllowed(const aKinds
  : TsgcTraderOrderKinds; aOrderType: TsgcTraderOrderType;
  aTimeInForce: TsgcTraderTimeInForce): Boolean;
begin
  Result := KindAllowed(aKinds, OrderKind(aOrderType, aTimeInForce,
    aTimeInForce = ttfPostOnly));
end;

class function TsgcTraderOrderEntryLogic.PostOnlyAllowed
  (const aKinds: TsgcTraderOrderKinds): Boolean;
begin
  Result := KindAllowed(aKinds, OrderKind(totLimit, ttfGTC, True));
end;

class function TsgcTraderOrderEntryLogic.FallbackType
  (const aTypes: TsgcTraderOrderEntryTypes; aOrderType: TsgcTraderOrderType)
  : TsgcTraderOrderType;
var
  vType: TsgcTraderOrderType;
begin
  if aOrderType in aTypes then
    Exit(aOrderType);
  if totLimit in aTypes then
    Exit(totLimit);
  for vType := Low(TsgcTraderOrderType) to High(TsgcTraderOrderType) do
    if vType in aTypes then
      Exit(vType);
  Result := totMarket;
end;

class function TsgcTraderOrderEntryLogic.HasLimitPrice
  (aOrderType: TsgcTraderOrderType): Boolean;
begin
  Result := aOrderType in [totLimit, totStopLimit, totTakeProfitLimit];
end;

class function TsgcTraderOrderEntryLogic.HasStopPrice
  (aOrderType: TsgcTraderOrderType): Boolean;
begin
  Result := aOrderType in [totStopMarket, totStopLimit, totTakeProfitMarket,
    totTakeProfitLimit];
end;

class function TsgcTraderOrderEntryLogic.BuildOrder(const aSymbol: string;
  aSide: TsgcTraderSide; aOrderType: TsgcTraderOrderType;
  aTimeInForce: TsgcTraderTimeInForce; aPostOnly, aReduceOnly: Boolean;
  const aPrice, aStopPrice, aQty: TsgcTraderDecimal): TsgcTraderOrder;
begin
  Result := Default (TsgcTraderOrder);
  Result.Symbol := aSymbol;
  Result.Side := aSide;
  Result.OrderType := aOrderType;
  Result.Qty := aQty;
  Result.ReduceOnly := aReduceOnly;
  Result.Status := tosPendingNew;
  if HasLimitPrice(aOrderType) then
    Result.Price := aPrice;
  if HasStopPrice(aOrderType) then
    Result.StopPrice := aStopPrice;
  if aPostOnly and (aOrderType = totLimit) then
    Result.TimeInForce := ttfPostOnly
  else if HasLimitPrice(aOrderType) and (aTimeInForce <> ttfPostOnly) then
    Result.TimeInForce := aTimeInForce
  else
    Result.TimeInForce := ttfGTC;
end;

class function TsgcTraderOrderEntryLogic.Summary(const aOrder: TsgcTraderOrder;
  const aInstrument: TsgcTraderInstrument): string;
begin
  Result := CS_OE_SIDE_CAPTION[aOrder.Side] + ' ' + FormatValue(aOrder.Qty,
    aInstrument.LotStep) + ' ' + aOrder.Symbol + ' ' +
    LowerCase(CS_OE_TYPE_CAPTION[aOrder.OrderType]);
  if HasStopPrice(aOrder.OrderType) then
    Result := Result + ' stop ' + FormatValue(aOrder.StopPrice,
      aInstrument.PriceTick);
  if HasLimitPrice(aOrder.OrderType) then
    Result := Result + ' ' + FormatValue(aOrder.Price, aInstrument.PriceTick) +
      ' ' + CS_OE_TIF_CAPTION[aOrder.TimeInForce];
  if aOrder.ReduceOnly then
    Result := Result + ', reduce only';
end;

class function TsgcTraderOrderEntryLogic.EditorFormatSettings: TFormatSettings;
begin
  Result := TFormatSettings.Invariant;
  Result.DecimalSeparator := '.';
  Result.ThousandSeparator := ' ';
end;

class function TsgcTraderOrderEntryLogic.EditorValue(aValue: Double;
  aDecimals: Integer): TsgcTraderDecimal;
begin
  if not TryParseInput(FormatDouble(aValue, Max(0, Min(18, aDecimals))), Result)
    or (Result.Sign < 0) then
    Result := TsgcTraderDecimal.Zero;
end;

class function TsgcTraderOrderEntryLogic.SideFollow(aSide: TsgcTraderSide)
  : TsgcTraderOrderEntryFollow;
begin
  if aSide = tsBuy then
    Result := tofBid
  else
    Result := tofAsk;
end;

class function TsgcTraderOrderEntryLogic.FollowPrice(const aInstrument
  : TsgcTraderInstrument; aFollow: TsgcTraderOrderEntryFollow;
  const aBid, aAsk: TsgcTraderDecimal): TsgcTraderDecimal;
var
  vSum: TsgcTraderDecimal;
begin
  Result := TsgcTraderDecimal.Zero;
  case aFollow of
    tofBid:
      Result := aBid;
    tofAsk:
      Result := aAsk;
    tofMid:
      if (aBid.Sign > 0) and (aAsk.Sign > 0) then
      begin
        vSum := aBid.Add(aAsk);
        if TryNotional(vSum, TsgcTraderDecimal.Create(5, 1), Result) then
          Result := SnapPrice(aInstrument, Result)
        else
          Result := aBid;
      end
      else if aBid.Sign > 0 then
        Result := aBid
      else
        Result := aAsk;
  end;
  if Result.Sign < 0 then
    Result := TsgcTraderDecimal.Zero;
end;

class function TsgcTraderOrderEntryLogic.EstimateFill(const aInstrument
  : TsgcTraderInstrument; const aLevels: array of TsgcTraderBookLevel;
  const aQty: TsgcTraderDecimal): TsgcTraderDecimal;
var
  vWanted, vTake, vLots: Int64;
  vSum: Double;
  i: Integer;
begin
  Result := TsgcTraderDecimal.Zero;
  if (Length(aLevels) = 0) or (aInstrument.PriceTick.Sign <= 0) then
    Exit;
  vWanted := 0;
  if (aQty.Sign > 0) and (aInstrument.LotStep.Sign > 0) then
    vWanted := aQty.ToTicks(aInstrument.LotStep);
  if vWanted <= 0 then
    Exit(TsgcTraderDecimal.FromTicks(aLevels[0].PriceTicks,
      aInstrument.PriceTick));
  vSum := 0;
  vLots := 0;
  for i := 0 to High(aLevels) do
  begin
    if vLots >= vWanted then
      Break;
    vTake := Min(aLevels[i].QtyLots, vWanted - vLots);
    if vTake <= 0 then
      Continue;
    vSum := vSum + aLevels[i].PriceTicks * 1.0 * vTake;
    Inc(vLots, vTake);
  end;
  if vLots <= 0 then
    Result := TsgcTraderDecimal.FromTicks(aLevels[0].PriceTicks,
      aInstrument.PriceTick)
  else
    Result := TsgcTraderDecimal.FromTicks(Round(vSum / vLots),
      aInstrument.PriceTick);
end;

class function TsgcTraderOrderEntryLogic.AvailableText(const aInstrument
  : TsgcTraderInstrument; const aAvailable: TsgcTraderDecimal;
  const aAsset: string): string;
var
  vDecimals: Integer;
  vUnit: TsgcTraderDecimal;
begin
  if SameText(aAsset, aInstrument.Symbol.Base) then
    vDecimals := StepDecimals(aInstrument.LotStep)
  else
    vDecimals := StepDecimals(aInstrument.PriceTick);
  if vDecimals > 0 then
    vUnit := TsgcTraderDecimal.Parse('0.' + StringOfChar('0',
      vDecimals - 1) + '1')
  else
    vUnit := TsgcTraderDecimal.Parse('1');
  Result := aAvailable.RoundToStep(vUnit, trmFloor).ToStringScale(vDecimals) +
    ' ' + aAsset;
end;

class function TsgcTraderOrderEntryLogic.PickedOrderType
  (aOrderType: TsgcTraderOrderType): TsgcTraderOrderType;
begin
  case aOrderType of
    totMarket:
      Result := totLimit;
    totStopMarket:
      Result := totStopLimit;
    totTakeProfitMarket:
      Result := totTakeProfitLimit;
  else
    Result := aOrderType;
  end;
end;

class function TsgcTraderOrderEntryLogic.AtBestPrice(aSide: TsgcTraderSide;
  const aBid, aAsk: TsgcTraderDecimal): TsgcTraderDecimal;
begin
  if aSide = tsBuy then
    Result := aAsk
  else
    Result := aBid;
  if Result.Sign <= 0 then
    Result := TsgcTraderDecimal.Zero;
end;

class function TsgcTraderOrderEntryLogic.AtBestRefusal(aSide: TsgcTraderSide;
  const aPrice, aQty: TsgcTraderDecimal): string;
begin
  if aPrice.Sign <= 0 then
  begin
    if aSide = tsBuy then
      Result := 'No best ask in the order book yet'
    else
      Result := 'No best bid in the order book yet';
  end
  else if aQty.Sign <= 0 then
    Result := 'No quantity: set the size in the order entry'
  else
    Result := '';
end;

class function TsgcTraderOrderEntryLogic.FlattenRefusal(const aInstrument
  : TsgcTraderInstrument): string;
begin
  if aInstrument.Kind = tmkLinearPerp then
    Result := ''
  else
    Result := 'A spot symbol has no position to flatten';
end;

class function TsgcTraderOrderEntryLogic.PreviewRows(const aInstrument
  : TsgcTraderInstrument; const aPreview: TsgcTraderOrderEntryPreview;
  const aAvailable: TsgcTraderDecimal; const aAvailableAsset: string;
  const aQty: TsgcTraderDecimal; aShowQty: Boolean): TsgcTraderOrderEntryRows;

  procedure DoAdd(const aCaption, aValue: string);
  var
    vRow: TsgcTraderOrderEntryRow;
  begin
    vRow.Caption := aCaption;
    vRow.Value := aValue;
    Result := Result + [vRow];
  end;

var
  vQuote, vFee: string;
begin
  Result := nil;
  vQuote := aInstrument.Symbol.Quote;
  DoAdd('Available', AvailableText(aInstrument, aAvailable, aAvailableAsset));
  if aShowQty then
    DoAdd('Quantity', FormatValue(aQty, aInstrument.LotStep) + ' ' +
      aInstrument.Symbol.Base);
  DoAdd('Cost', FormatDouble(aPreview.Notional, 2) + ' ' + vQuote);
  if aPreview.FeeExact.IsZero then
    vFee := FormatDouble(aPreview.Fee, 4)
  else
    vFee := aPreview.FeeExact.ToStringScale
      (EnsureRange(aPreview.FeeExact.Scale, 4, 8));
  DoAdd('Fee ' + IfThen(aPreview.Maker, 'maker', 'taker') + ' ' +
    FeeRateText(aPreview.Rate, aPreview.FeesDefault), vFee + ' ' + vQuote);
  if aInstrument.Kind = tmkLinearPerp then
  begin
    DoAdd('Margin', FormatDouble(aPreview.Margin, 2) + ' ' + vQuote);
    if aPreview.Liquidation > 0 then
      DoAdd('Liq. price', FormatDouble(aPreview.Liquidation,
        StepDecimals(aInstrument.PriceTick)))
    else
      DoAdd('Liq. price', 'none');
  end;
end;

class function TsgcTraderOrderEntryLogic.Prefill(const aInstrument
  : TsgcTraderInstrument; aSide: TsgcTraderSide;
  aOrderType: TsgcTraderOrderType; const aPrice: TsgcTraderDecimal)
  : TsgcTraderOrderEntryPrefill;
var
  vPrice: TsgcTraderDecimal;
begin
  Result := Default (TsgcTraderOrderEntryPrefill);
  Result.Side := aSide;
  Result.OrderType := aOrderType;
  Result.LimitPrice := TsgcTraderDecimal.Zero;
  Result.StopPrice := TsgcTraderDecimal.Zero;
  Result.Follow := tofNone;
  if (aPrice.Sign <= 0) or (aOrderType = totMarket) or
    not KindAllowed(aInstrument.OrderKinds, OrderKind(aOrderType, ttfGTC, False))
  then
    Exit;
  vPrice := SnapPrice(aInstrument, aPrice);
  if vPrice.Sign <= 0 then
    Exit;
  if HasLimitPrice(aOrderType) then
    Result.LimitPrice := vPrice;
  if HasStopPrice(aOrderType) then
    Result.StopPrice := vPrice;
  Result.Valid := True;
end;

function sgcTraderOrderEntryAvailable(const aBalances
  : TArray<TsgcTraderBalance>; const aAsset: string; aPerp: Boolean)
  : TsgcTraderDecimal;
var
  i: Integer;
begin
  if aPerp then
    for i := 0 to High(aBalances) do
      if SameText(aBalances[i].Asset,
        aAsset + CS_SGCTRADER_FUTURES_BALANCE_SUFFIX) then
        Exit(aBalances[i].Free);
  Result := TsgcTraderDecimal.Zero;
  for i := 0 to High(aBalances) do
    if SameText(aBalances[i].Asset, aAsset) then
      Exit(aBalances[i].Free);
end;

end.
