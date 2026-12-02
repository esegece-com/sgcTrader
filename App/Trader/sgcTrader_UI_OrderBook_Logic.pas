{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_OrderBook_Logic;

{$I sgcVer.inc}

interface

uses
  System.SysUtils,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types;

const
  CS_SGCTRADER_OB_GROUPINGS: array [0 .. 6] of Integer = (1, 2, 5, 10,
    25, 50, 100);
  CS_SGCTRADER_OB_GROUPING_DEFAULT = 0;

type
  TsgcTraderOBSide = (obsBid, obsAsk);

  { one price level after the tick grouping, in ticks and lots of the
    instrument; CumLots is the running total from the best level }
  TsgcTraderOBLevel = record
    PriceTicks: Int64;
    QtyLots: Int64;
    CumLots: Int64;
  end;

  TsgcTraderOBLevels = TArray<TsgcTraderOBLevel>;

  TsgcTraderOBRowKind = (obrEmpty, obrAsk, obrSpread, obrBid);

  { one display row of the ladder: asks on top (best ask just above the
    spread row), bids below }
  TsgcTraderOBRow = record
    Kind: TsgcTraderOBRowKind;
    PriceTicks: Int64;
    QtyLots: Int64;
    CumLots: Int64;
  end;

  TsgcTraderOBRows = TArray<TsgcTraderOBRow>;

  { the columns of a book row: 0 price, 1 size, 2 total }
  TsgcTraderOBCellSet = set of 0 .. 2;

  TsgcTraderOBSpreadInfo = record
    Valid: Boolean;
    SpreadTicks: Int64;
    { best bid + best ask in ticks: twice the mid, kept integer }
    MidTicks2: Int64;
    { spread / mid in basis points, 2 decimals, rounded half up }
    Bps: TsgcTraderDecimal;
  end;

  { one point of a cumulative depth curve, X = price, Y = cumulative size }
  TsgcTraderOBDepthPoint = record
    PriceTicks: Int64;
    CumLots: Int64;
  end;

  TsgcTraderOBDepthPoints = TArray<TsgcTraderOBDepthPoint>;

  { the open orders of one price bucket: buy orders bucket like bids (floor),
    sell orders like asks (ceiling); remaining quantity in lots }
  TsgcTraderOBOwnLevel = record
    PriceTicks: Int64;
    BuyLots: Int64;
    SellLots: Int64;
  end;

  TsgcTraderOBOwnLevels = TArray<TsgcTraderOBOwnLevel>;

  { one row of the DOM ladder (one grouped tick per row, highest price on
    top); sizes are 0 when the book has no level at the row price }
  TsgcTraderOBLadderRow = record
    PriceTicks: Int64;
    BidLots: Int64;
    AskLots: Int64;
    OwnBuyLots: Int64;
    OwnSellLots: Int64;
  end;

  TsgcTraderOBLadderRows = TArray<TsgcTraderOBLadderRow>;

  { the bucket (in ticks) of a price for a grouping factor: bids round down
    (floor), asks round up (ceiling), correct for negative prices too }
function sgcTraderOBBucket(aPriceTicks: Int64; aFactor: Integer;
  aSide: TsgcTraderOBSide): Int64;
{ groups the levels (best first) by aFactor ticks, merges the levels that fall
  into the same bucket, sums their lots and fills the running total; at most
  aMaxLevels levels; aOut is reused (only grown); returns the level count }
function sgcTraderOBGroupLevels(const aLevels: array of TsgcTraderBookLevel;
  aSide: TsgcTraderOBSide; aFactor, aMaxLevels: Integer;
  var aOut: TsgcTraderOBLevels): Integer;
function sgcTraderOBSpread(aBestBidTicks, aBestAskTicks: Int64)
  : TsgcTraderOBSpreadInfo;
{ the mid price (bid + ask) / 2 at the tick scale + 1 }
function sgcTraderOBMidPrice(aMidTicks2: Int64; const aTick: TsgcTraderDecimal)
  : TsgcTraderDecimal;
{ the decimals of a price step: the normalised scale of aFactor * aStep }
function sgcTraderOBStepDecimals(const aStep: TsgcTraderDecimal;
  aFactor: Integer): Integer;
{ aTicks * aStep with exactly aDecimals decimals }
function sgcTraderOBFormatTicks(aTicks: Int64; const aStep: TsgcTraderDecimal;
  aDecimals: Integer): string;
{ the mid with aDecimals decimals, one more when the mid is half a tick }
function sgcTraderOBFormatMid(aMidTicks2: Int64; const aTick: TsgcTraderDecimal;
  aDecimals: Integer): string;
{ rows per side that fit aAvail pixels with one spread row, 1..aMax }
function sgcTraderOBRowsPerSide(aAvail, aRowHeight, aMax: Integer): Integer;
{ 2 * aRowsPerSide + 1 rows: asks 0..N-1 (best ask at N-1), the spread row
  at N, bids N+1.. (best bid at N+1); missing levels are obrEmpty }
procedure sgcTraderOBAssignRows(const aBids, aAsks: TsgcTraderOBLevels;
  aBidCount, aAskCount, aRowsPerSide: Integer; var aRows: TsgcTraderOBRows);
{ +1 when the size of the same level grew, -1 when it shrank, 0 when the
  side or the price of the slot changed or the size is the same }
function sgcTraderOBSizeDirection(const aOld, aNew: TsgcTraderOBRow): Integer;
{ the depth bar width in pixels of a book row, aWidth * CumLots / aMaxCum
  rounded as the paint does; 0 for the spread and empty rows, without a
  total or without a width }
function sgcTraderOBBarWidth(const aRow: TsgcTraderOBRow; aMaxCum: Int64;
  aWidth: Integer): Integer;
{ what a book row shows differently: aCells returns the columns whose text
  changed (every column when the kind changed); True when anything visible
  changed, a text, the side colour or the depth bar width (aOldBar and
  aNewBar in pixels). The spread row is compared by its texts, not here }
function sgcTraderOBRowDiff(const aOld, aNew: TsgcTraderOBRow;
  aOldBar, aNewBar: Integer; out aCells: TsgcTraderOBCellSet): Boolean;
{ an ended flash (aPending) rides on the frame this tick asks for already
  (aFrame), otherwise it gets a frame of its own once no frame was asked for
  during aHoldMs }
function sgcTraderOBFlashClearDue(aPending, aFrame: Boolean;
  aNowMs, aLastFrameMs, aHoldMs: Int64): Boolean;
function sgcTraderOBGroupingCaption(aIndex: Integer): string;
{ True when the price lies inside aRangeBps basis points of the mid on the
  side of the level (bids at or above mid - range, asks at or below
  mid + range); aRangeBps <= 0 keeps every level }
function sgcTraderOBDepthInRange(aPriceTicks: Int64; aSide: TsgcTraderOBSide;
  aMidTicks2: Int64; aRangeBps: Integer): Boolean;
{ the step points of the cumulative depth curve of the first aCount grouped
  levels (best first) inside the range, ordered by rising price: bids from the
  lowest kept level up to the best bid, ending with (best bid, 0); asks from
  (best ask, 0) up to the highest kept level; aOut is reused (only grown);
  returns the point count (2 per kept level, 0 when none is kept) }
function sgcTraderOBDepthPoints(const aLevels: TsgcTraderOBLevels;
  aCount: Integer; aSide: TsgcTraderOBSide; aMidTicks2: Int64;
  aRangeBps: Integer; var aOut: TsgcTraderOBDepthPoints): Integer;
{ the cumulative size at a price: bids, the lots priced at or above it;
  asks, the lots priced at or below it }
function sgcTraderOBDepthCumAt(const aLevels: TsgcTraderOBLevels;
  aCount: Integer; aSide: TsgcTraderOBSide; aPriceTicks: Int64): Int64;
{ a number mask with exactly aDecimals decimals ('0', '0.00', ...) }
function sgcTraderOBNumberMask(aDecimals: Integer): string;
{ the price of the top row of a ladder of aRowCount rows spaced aStepTicks
  apart, so the bucket of aCentreTicks sits at row aRowCount div 2 }
function sgcTraderOBLadderTop(aCentreTicks: Int64;
  aStepTicks, aRowCount: Integer): Int64;
function sgcTraderOBLadderPrice(aTopTicks: Int64;
  aStepTicks, aRow: Integer): Int64;
{ the row of a bucket price, -1 when the price is not on the ladder grid or
  outside 0..aRowCount - 1 }
function sgcTraderOBLadderRow(aTopTicks: Int64; aStepTicks, aRowCount: Integer;
  aPriceTicks: Int64): Integer;
{ aggregates the open orders of aSymbol with a limit price into buckets of
  aFactor ticks (remaining quantity = Qty - FilledQty, in lots); aOut is
  reused (only grown); returns the bucket count }
function sgcTraderOBOwnOrders(const aOrders: array of TsgcTraderOrder;
  const aSymbol: string; const aTick, aLot: TsgcTraderDecimal; aFactor: Integer;
  var aOut: TsgcTraderOBOwnLevels): Integer;
{ fills aRowCount ladder rows from aTopTicks down by aStepTicks with the
  grouped bids, asks and own orders (all at the same grouping); rows beyond
  the book keep zero sizes; aRows is reused when its length is aRowCount }
procedure sgcTraderOBLadderFill(const aBids: TsgcTraderOBLevels;
  aBidCount: Integer; const aAsks: TsgcTraderOBLevels; aAskCount: Integer;
  const aOwn: TsgcTraderOBOwnLevels; aOwnCount: Integer; aTopTicks: Int64;
  aStepTicks, aRowCount: Integer; var aRows: TsgcTraderOBLadderRows);
// first visible ladder row that puts the inside market (best ask row above
// best bid row) in the middle of aVisible rows
function sgcTraderOBLadderCentreRow(aBidRow, aAskRow,
  aVisible: Integer): Integer;
// True when the view keeps fewer than a quarter of its rows on either side of
// the inside market (or the market left the view): time to centre again
function sgcTraderOBLadderNeedsCentre(aBidRow, aAskRow, aTopRow,
  aVisible: Integer): Boolean;
// depth crosshair readout: "price / cumulative size"
function sgcTraderOBDepthReadout(aPriceTicks, aCumLots: Int64;
  const aTick, aLot: TsgcTraderDecimal;
  aPriceDecimals, aQtyDecimals: Integer): string;

implementation

function sgcTraderOBBucket(aPriceTicks: Int64; aFactor: Integer;
  aSide: TsgcTraderOBSide): Int64;
var
  vQuot: Int64;
begin
  if aFactor <= 1 then
    Exit(aPriceTicks);
  vQuot := aPriceTicks div aFactor;
  if (aPriceTicks mod aFactor) <> 0 then
  begin
    if (aSide = obsBid) and (aPriceTicks < 0) then
      Dec(vQuot)
    else if (aSide = obsAsk) and (aPriceTicks > 0) then
      Inc(vQuot);
  end;
  Result := vQuot * aFactor;
end;

function sgcTraderOBGroupLevels(const aLevels: array of TsgcTraderBookLevel;
  aSide: TsgcTraderOBSide; aFactor, aMaxLevels: Integer;
  var aOut: TsgcTraderOBLevels): Integer;
var
  i: Integer;
  vBucket, vCum: Int64;
begin
  Result := 0;
  if aMaxLevels <= 0 then
    Exit;
  if Length(aOut) < aMaxLevels then
    SetLength(aOut, aMaxLevels);
  vCum := 0;
  for i := 0 to High(aLevels) do
  begin
    if aLevels[i].QtyLots <= 0 then
      Continue;
    vBucket := sgcTraderOBBucket(aLevels[i].PriceTicks, aFactor, aSide);
    if (Result > 0) and (aOut[Result - 1].PriceTicks = vBucket) then
      Inc(aOut[Result - 1].QtyLots, aLevels[i].QtyLots)
    else
    begin
      if Result = aMaxLevels then
        Break;
      aOut[Result].PriceTicks := vBucket;
      aOut[Result].QtyLots := aLevels[i].QtyLots;
      Inc(Result);
    end;
    Inc(vCum, aLevels[i].QtyLots);
    aOut[Result - 1].CumLots := vCum;
  end;
end;

function sgcTraderOBSpread(aBestBidTicks, aBestAskTicks: Int64)
  : TsgcTraderOBSpreadInfo;
var
  vSpread, vSum, vBps: Int64;
begin
  Result.Valid := False;
  Result.SpreadTicks := 0;
  Result.MidTicks2 := 0;
  Result.Bps := TsgcTraderDecimal.Zero;
  vSum := aBestBidTicks + aBestAskTicks;
  if (aBestBidTicks <= 0) or (aBestAskTicks <= 0) or (vSum <= 0) then
    Exit;
  vSpread := aBestAskTicks - aBestBidTicks;
  Result.Valid := True;
  Result.SpreadTicks := vSpread;
  Result.MidTicks2 := vSum;
  // bps * 100 = spread * 2,000,000 / sum, rounded half up (away from zero)
  vBps := (Abs(vSpread) * 2000000 * 2 + vSum) div (2 * vSum);
  if vSpread < 0 then
    vBps := -vBps;
  Result.Bps := TsgcTraderDecimal.Create(vBps, 2);
end;

function sgcTraderOBMidPrice(aMidTicks2: Int64; const aTick: TsgcTraderDecimal)
  : TsgcTraderDecimal;
begin
  Result := TsgcTraderDecimal.FromTicks(aMidTicks2, aTick).MulInt(5);
  Result := TsgcTraderDecimal.Create(Result.Mantissa, Result.Scale + 1);
end;

function sgcTraderOBStepDecimals(const aStep: TsgcTraderDecimal;
  aFactor: Integer): Integer;
var
  vMantissa: Int64;
begin
  if aFactor < 1 then
    aFactor := 1;
  vMantissa := aStep.Mantissa * aFactor;
  Result := aStep.Scale;
  while (Result > 0) and (vMantissa mod 10 = 0) do
  begin
    vMantissa := vMantissa div 10;
    Dec(Result);
  end;
end;

function sgcTraderOBFormatTicks(aTicks: Int64; const aStep: TsgcTraderDecimal;
  aDecimals: Integer): string;
begin
  Result := TsgcTraderDecimal.FromTicks(aTicks, aStep).ToStringScale(aDecimals);
end;

function sgcTraderOBFormatMid(aMidTicks2: Int64; const aTick: TsgcTraderDecimal;
  aDecimals: Integer): string;
begin
  if not Odd(aMidTicks2) then
    Result := sgcTraderOBFormatTicks(aMidTicks2 div 2, aTick, aDecimals)
  else
    Result := sgcTraderOBMidPrice(aMidTicks2, aTick)
      .ToStringScale(aDecimals + 1);
end;

function sgcTraderOBRowsPerSide(aAvail, aRowHeight, aMax: Integer): Integer;
begin
  if aRowHeight <= 0 then
    Result := 1
  else
    Result := ((aAvail div aRowHeight) - 1) div 2;
  if Result > aMax then
    Result := aMax;
  if Result < 1 then
    Result := 1;
end;

procedure sgcTraderOBAssignRows(const aBids, aAsks: TsgcTraderOBLevels;
  aBidCount, aAskCount, aRowsPerSide: Integer; var aRows: TsgcTraderOBRows);
var
  i, vRow: Integer;
begin
  if aRowsPerSide < 1 then
    aRowsPerSide := 1;
  if Length(aRows) <> 2 * aRowsPerSide + 1 then
    SetLength(aRows, 2 * aRowsPerSide + 1);
  for i := 0 to High(aRows) do
  begin
    aRows[i].Kind := obrEmpty;
    aRows[i].PriceTicks := 0;
    aRows[i].QtyLots := 0;
    aRows[i].CumLots := 0;
  end;
  for i := 0 to aRowsPerSide - 1 do
  begin
    if i < aAskCount then
    begin
      vRow := aRowsPerSide - 1 - i;
      aRows[vRow].Kind := obrAsk;
      aRows[vRow].PriceTicks := aAsks[i].PriceTicks;
      aRows[vRow].QtyLots := aAsks[i].QtyLots;
      aRows[vRow].CumLots := aAsks[i].CumLots;
    end;
    if i < aBidCount then
    begin
      vRow := aRowsPerSide + 1 + i;
      aRows[vRow].Kind := obrBid;
      aRows[vRow].PriceTicks := aBids[i].PriceTicks;
      aRows[vRow].QtyLots := aBids[i].QtyLots;
      aRows[vRow].CumLots := aBids[i].CumLots;
    end;
  end;
  aRows[aRowsPerSide].Kind := obrSpread;
end;

function sgcTraderOBSizeDirection(const aOld, aNew: TsgcTraderOBRow): Integer;
begin
  Result := 0;
  if (aOld.Kind <> aNew.Kind) or not(aNew.Kind in [obrAsk, obrBid]) or
    (aOld.PriceTicks <> aNew.PriceTicks) then
    Exit;
  if aNew.QtyLots > aOld.QtyLots then
    Result := 1
  else if aNew.QtyLots < aOld.QtyLots then
    Result := -1;
end;

function sgcTraderOBBarWidth(const aRow: TsgcTraderOBRow; aMaxCum: Int64;
  aWidth: Integer): Integer;
begin
  Result := 0;
  if not(aRow.Kind in [obrAsk, obrBid]) or (aMaxCum <= 0) or (aWidth <= 0) then
    Exit;
  Result := Round(aWidth * aRow.CumLots / aMaxCum);
  if Result < 0 then
    Result := 0
  else if Result > aWidth then
    Result := aWidth;
end;

function sgcTraderOBRowDiff(const aOld, aNew: TsgcTraderOBRow;
  aOldBar, aNewBar: Integer; out aCells: TsgcTraderOBCellSet): Boolean;
begin
  aCells := [];
  if aOld.Kind <> aNew.Kind then
    aCells := [0, 1, 2]
  else if aNew.Kind in [obrAsk, obrBid] then
  begin
    if aOld.PriceTicks <> aNew.PriceTicks then
      Include(aCells, 0);
    if aOld.QtyLots <> aNew.QtyLots then
      Include(aCells, 1);
    if aOld.CumLots <> aNew.CumLots then
      Include(aCells, 2);
  end;
  Result := (aCells <> []) or (aOldBar <> aNewBar);
end;

function sgcTraderOBFlashClearDue(aPending, aFrame: Boolean;
  aNowMs, aLastFrameMs, aHoldMs: Int64): Boolean;
begin
  Result := aPending and (aFrame or (aNowMs - aLastFrameMs >= aHoldMs));
end;

function sgcTraderOBGroupingCaption(aIndex: Integer): string;
begin
  if (aIndex >= Low(CS_SGCTRADER_OB_GROUPINGS)) and
    (aIndex <= High(CS_SGCTRADER_OB_GROUPINGS)) then
    Result := IntToStr(CS_SGCTRADER_OB_GROUPINGS[aIndex]) + 'x'
  else
    Result := '';
end;

function sgcTraderOBDepthInRange(aPriceTicks: Int64; aSide: TsgcTraderOBSide;
  aMidTicks2: Int64; aRangeBps: Integer): Boolean;
begin
  if aRangeBps <= 0 then
    Exit(True);
  // 2 * price * 10000 against (bid + ask) * (10000 -/+ range)
  if aSide = obsBid then
    Result := aPriceTicks * 20000 >= aMidTicks2 * (10000 - aRangeBps)
  else
    Result := aPriceTicks * 20000 <= aMidTicks2 * (10000 + aRangeBps);
end;

function sgcTraderOBDepthPoints(const aLevels: TsgcTraderOBLevels;
  aCount: Integer; aSide: TsgcTraderOBSide; aMidTicks2: Int64;
  aRangeBps: Integer; var aOut: TsgcTraderOBDepthPoints): Integer;
var
  i, vKept: Integer;

  procedure DoAdd(aPrice, aCum: Int64);
  begin
    aOut[Result].PriceTicks := aPrice;
    aOut[Result].CumLots := aCum;
    Inc(Result);
  end;

begin
  Result := 0;
  if aCount > Length(aLevels) then
    aCount := Length(aLevels);
  vKept := 0;
  while (vKept < aCount) and sgcTraderOBDepthInRange(aLevels[vKept].PriceTicks,
    aSide, aMidTicks2, aRangeBps) do
    Inc(vKept);
  if vKept = 0 then
    Exit;
  if Length(aOut) < 2 * vKept then
    SetLength(aOut, 2 * vKept);
  if aSide = obsBid then
  begin
    // left to right: the deepest kept level up to the best bid
    DoAdd(aLevels[vKept - 1].PriceTicks, aLevels[vKept - 1].CumLots);
    for i := vKept - 2 downto 0 do
    begin
      DoAdd(aLevels[i + 1].PriceTicks, aLevels[i].CumLots);
      DoAdd(aLevels[i].PriceTicks, aLevels[i].CumLots);
    end;
    DoAdd(aLevels[0].PriceTicks, 0);
  end
  else
  begin
    DoAdd(aLevels[0].PriceTicks, 0);
    DoAdd(aLevels[0].PriceTicks, aLevels[0].CumLots);
    for i := 1 to vKept - 1 do
    begin
      DoAdd(aLevels[i].PriceTicks, aLevels[i - 1].CumLots);
      DoAdd(aLevels[i].PriceTicks, aLevels[i].CumLots);
    end;
  end;
end;

function sgcTraderOBDepthCumAt(const aLevels: TsgcTraderOBLevels;
  aCount: Integer; aSide: TsgcTraderOBSide; aPriceTicks: Int64): Int64;
var
  i: Integer;
begin
  Result := 0;
  if aCount > Length(aLevels) then
    aCount := Length(aLevels);
  for i := 0 to aCount - 1 do
  begin
    if ((aSide = obsBid) and (aLevels[i].PriceTicks < aPriceTicks)) or
      ((aSide = obsAsk) and (aLevels[i].PriceTicks > aPriceTicks)) then
      Break;
    Result := aLevels[i].CumLots;
  end;
end;

function sgcTraderOBNumberMask(aDecimals: Integer): string;
begin
  if aDecimals <= 0 then
    Result := '0'
  else
    Result := '0.' + StringOfChar('0', aDecimals);
end;

function sgcTraderOBLadderTop(aCentreTicks: Int64;
  aStepTicks, aRowCount: Integer): Int64;
begin
  if aStepTicks < 1 then
    aStepTicks := 1;
  Result := sgcTraderOBBucket(aCentreTicks, aStepTicks, obsBid) +
    Int64(aRowCount div 2) * aStepTicks;
end;

function sgcTraderOBLadderPrice(aTopTicks: Int64;
  aStepTicks, aRow: Integer): Int64;
begin
  Result := aTopTicks - Int64(aRow) * aStepTicks;
end;

function sgcTraderOBLadderRow(aTopTicks: Int64; aStepTicks, aRowCount: Integer;
  aPriceTicks: Int64): Integer;
var
  vDiff: Int64;
begin
  Result := -1;
  if aStepTicks < 1 then
    Exit;
  vDiff := aTopTicks - aPriceTicks;
  if (vDiff < 0) or (vDiff mod aStepTicks <> 0) then
    Exit;
  vDiff := vDiff div aStepTicks;
  if vDiff < aRowCount then
    Result := vDiff;
end;

function sgcTraderOBOwnOrders(const aOrders: array of TsgcTraderOrder;
  const aSymbol: string; const aTick, aLot: TsgcTraderDecimal; aFactor: Integer;
  var aOut: TsgcTraderOBOwnLevels): Integer;
var
  i, j: Integer;
  vPrice, vLots, vFilled, vBucket: Int64;
  vSide: TsgcTraderOBSide;
begin
  Result := 0;
  if (aTick.Sign <= 0) or (aLot.Sign <= 0) then
    Exit;
  for i := 0 to High(aOrders) do
  begin
    if not SameText(aOrders[i].Symbol, aSymbol) then
      Continue;
    if not(aOrders[i].Status in [tosPendingNew, tosNew, tosPartiallyFilled,
      tosPendingCancel]) then
      Continue;
    if (aOrders[i].Price.Sign <= 0) or not aOrders[i].Price.TryToTicks(aTick,
      vPrice) or not aOrders[i].Qty.TryToTicks(aLot, vLots) then
      Continue;
    if aOrders[i].FilledQty.TryToTicks(aLot, vFilled) then
      Dec(vLots, vFilled);
    if vLots <= 0 then
      Continue;
    if aOrders[i].Side = tsBuy then
      vSide := obsBid
    else
      vSide := obsAsk;
    vBucket := sgcTraderOBBucket(vPrice, aFactor, vSide);
    j := 0;
    while (j < Result) and (aOut[j].PriceTicks <> vBucket) do
      Inc(j);
    if j = Result then
    begin
      if Length(aOut) <= Result then
        SetLength(aOut, Result + 8);
      aOut[j].PriceTicks := vBucket;
      aOut[j].BuyLots := 0;
      aOut[j].SellLots := 0;
      Inc(Result);
    end;
    if vSide = obsBid then
      Inc(aOut[j].BuyLots, vLots)
    else
      Inc(aOut[j].SellLots, vLots);
  end;
end;

procedure sgcTraderOBLadderFill(const aBids: TsgcTraderOBLevels;
  aBidCount: Integer; const aAsks: TsgcTraderOBLevels; aAskCount: Integer;
  const aOwn: TsgcTraderOBOwnLevels; aOwnCount: Integer; aTopTicks: Int64;
  aStepTicks, aRowCount: Integer; var aRows: TsgcTraderOBLadderRows);
var
  i, vRow: Integer;
begin
  if aRowCount < 0 then
    aRowCount := 0;
  if Length(aRows) <> aRowCount then
    SetLength(aRows, aRowCount);
  for i := 0 to aRowCount - 1 do
  begin
    aRows[i].PriceTicks := sgcTraderOBLadderPrice(aTopTicks, aStepTicks, i);
    aRows[i].BidLots := 0;
    aRows[i].AskLots := 0;
    aRows[i].OwnBuyLots := 0;
    aRows[i].OwnSellLots := 0;
  end;
  for i := 0 to aBidCount - 1 do
  begin
    vRow := sgcTraderOBLadderRow(aTopTicks, aStepTicks, aRowCount,
      aBids[i].PriceTicks);
    if vRow >= 0 then
      aRows[vRow].BidLots := aBids[i].QtyLots;
  end;
  for i := 0 to aAskCount - 1 do
  begin
    vRow := sgcTraderOBLadderRow(aTopTicks, aStepTicks, aRowCount,
      aAsks[i].PriceTicks);
    if vRow >= 0 then
      aRows[vRow].AskLots := aAsks[i].QtyLots;
  end;
  for i := 0 to aOwnCount - 1 do
  begin
    vRow := sgcTraderOBLadderRow(aTopTicks, aStepTicks, aRowCount,
      aOwn[i].PriceTicks);
    if vRow >= 0 then
    begin
      Inc(aRows[vRow].OwnBuyLots, aOwn[i].BuyLots);
      Inc(aRows[vRow].OwnSellLots, aOwn[i].SellLots);
    end;
  end;
end;

function sgcTraderOBLadderCentreRow(aBidRow, aAskRow,
  aVisible: Integer): Integer;
begin
  if aVisible < 1 then
    aVisible := 1;
  Result := aAskRow - (aVisible - (aBidRow - aAskRow + 1)) div 2;
  if Result < 0 then
    Result := 0;
end;

function sgcTraderOBLadderNeedsCentre(aBidRow, aAskRow, aTopRow,
  aVisible: Integer): Boolean;
var
  vMargin: Integer;
begin
  vMargin := aVisible div 4;
  Result := (aAskRow - aTopRow < vMargin) or
    (aTopRow + aVisible - 1 - aBidRow < vMargin);
end;

function sgcTraderOBDepthReadout(aPriceTicks, aCumLots: Int64;
  const aTick, aLot: TsgcTraderDecimal;
  aPriceDecimals, aQtyDecimals: Integer): string;
begin
  Result := sgcTraderOBFormatTicks(aPriceTicks, aTick, aPriceDecimals) + ' / ' +
    sgcTraderOBFormatTicks(aCumLots, aLot, aQtyDecimals);
end;

end.
