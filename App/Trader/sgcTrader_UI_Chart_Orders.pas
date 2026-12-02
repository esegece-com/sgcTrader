{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Chart_Orders;

{$I sgcVer.inc}
{ Order lines of the chart (phase 5.3a), pure logic, no VCL.

  Every open order of the broker and symbol of the chart is a horizontal line
  drawing with the Key 'order:<client order id>'. The panel builds the wanted
  lines from the account snapshot (sgcTraderChartOrderLines), the current
  lines from the chart drawings, and applies the changes of
  sgcTraderChartOrderLinesDiff: drawings with any other key (the drawings of
  the user) are never touched, and order lines are never saved into the
  drawings JSON (sgcTraderChartDrawingSaved).

  A drag of an order line amends the limit price (sgcTraderChartOrderDrop
  snaps the drop to the tick); a click on its cancel box cancels the order.
  While a command is in flight (TsgcTraderChartOrderPending) the line shows
  the new price with a marker and cannot be dragged; the account snapshot
  ends it (sgcTraderChartOrderPendingState).

  Phase 5.3c: the open position of the chart symbol is a line at the entry
  price (key 'position:<symbol>') with its unrealized PnL, and a locked
  dotted line at the liquidation price (key 'liq:<symbol>'). A drag of the
  position line places a reduce only take profit market or stop market
  order for the whole position at the drop (sgcTraderChartBracketDrop,
  sgcTraderChartBracketOrder); the position line itself always goes back.
  Reduce only TP and SL orders of the position read "TP 0.010 @ 61000.00
  +10.00" (sgcTraderChartBracketOrderText). }

interface

uses
  System.SysUtils, System.Math,
  // sgc
  sgcTrader_Decimal, sgcTrader_Types;

const
  CS_SGCTRADER_CHART_ORDER_KEY = 'order:';
  { a command the account does not answer within this time is given up: the
    line goes back to the order }
  CS_SGCTRADER_CHART_ORDER_PENDING_MS = 10000;
  CS_SGCTRADER_CHART_ORDER_AMENDING = 'amending';
  CS_SGCTRADER_CHART_ORDER_CANCELLING = 'cancelling';

type
  { one order line as the panel draws it }
  TsgcTraderChartOrderLine = record
    Key: string;
    ClientOrderId: string;
    Text: string;
    Price: TsgcTraderDecimal;
    Side: TsgcTraderSide;
    Color: Cardinal;
    Dashed: Boolean;
    { can be dragged now: an open order with a limit price and no command of
      the chart in flight }
    Amendable: Boolean;
  end;

  TsgcTraderChartOrderLines = TArray<TsgcTraderChartOrderLine>;

  { a drawing of the chart as the diff sees it, any key }
  TsgcTraderChartLineState = record
    Key: string;
    Text: string;
    Price: Double;
    Color: Cardinal;
    Dashed: Boolean;
    Amendable: Boolean;
  end;

  TsgcTraderChartOrderLineAction = (tolAdd, tolUpdate, tolRemove);

  TsgcTraderChartOrderLineChange = record
    Action: TsgcTraderChartOrderLineAction;
    Key: string;
    { tolAdd and tolUpdate }
    Line: TsgcTraderChartOrderLine;
  end;

  TsgcTraderChartOrderLineChanges = TArray<TsgcTraderChartOrderLineChange>;

  { the drop of a dragged order line }
  TsgcTraderChartOrderDrop = (todUnchanged, todAmend, todOutOfRange);

  TsgcTraderChartOrderCommand = (tocAmend, tocCancel);

  { a command of the chart in flight }
  TsgcTraderChartOrderPending = record
    ClientOrderId: string;
    Command: TsgcTraderChartOrderCommand;
    { tocAmend: the new price }
    Price: TsgcTraderDecimal;
    { UpdateTime of the order when the command was sent }
    UpdateTime: Int64;
    SinceMs: Int64;
  end;

  TsgcTraderChartOrderPendings = TArray<TsgcTraderChartOrderPending>;

  { topDone: the account shows the result (or the order left the open
    orders); topFailed: the broker answered without it or the time ran out }
  TsgcTraderChartOrderPendingState = (topWaiting, topDone, topFailed);

function sgcTraderChartOrderKey(const aClientOrderId: string): string;
function sgcTraderChartIsOrderKey(const aKey: string): Boolean;
{ the client order id of an order key, '' for any other key }
function sgcTraderChartOrderIdOfKey(const aKey: string): string;
{ False for an order, position or liquidation key: those lines are never
  saved into the drawings JSON (and a file never holds one, so nothing is
  ignored on load) }
function sgcTraderChartDrawingSaved(const aKey: string): Boolean;
{ working at the venue: new or partially filled }
function sgcTraderChartOrderIsOpen(const aOrder: TsgcTraderOrder): Boolean;
{ stop and take profit orders, drawn dashed }
function sgcTraderChartOrderIsStop(aType: TsgcTraderOrderType): Boolean;
{ the price of the line: StopPrice for the stop and take profit market
  orders, Price for the others; False when it is not positive (market) }
function sgcTraderChartOrderLinePrice(const aOrder: TsgcTraderOrder;
  out aPrice: TsgcTraderDecimal): Boolean;
{ AmendOrder changes the limit price: open limit, stop limit and take profit
  limit orders }
function sgcTraderChartOrderCanAmend(const aOrder: TsgcTraderOrder): Boolean;
{ "Buy 0.00100 @ 60000.00", "Sell stop 0.5 @ 59000.0 (filled 0.2)", with
  " (aMarker)" at the end when aMarker is not empty; invariant dot }
function sgcTraderChartOrderText(const aOrder: TsgcTraderOrder;
  const aPrice: TsgcTraderDecimal; aPriceDecimals, aQtyDecimals: Integer;
  const aMarker: string): string;
{ the line of one order; aPending (nil = none) is the command in flight of
  the order. False when the order has no line (market, no price) }
function sgcTraderChartOrderLineOf(const aOrder: TsgcTraderOrder;
  aPending: Pointer; aPriceDecimals, aQtyDecimals: Integer;
  aBuyColor, aSellColor: Cardinal; out aLine: TsgcTraderChartOrderLine)
  : Boolean;
{ the index of the command in flight of an order, -1 when none }
function sgcTraderChartOrderPendingIndex(const aPending
  : TsgcTraderChartOrderPendings; const aClientOrderId: string): Integer;
{ the lines of the open orders on aSymbol, in the order of aOrders }
{ aPositions: the reduce only TP and SL orders of the position of aSymbol
  read "TP <qty> @ <price>  <pnl>" (sgcTraderChartBracketOrderText) }
function sgcTraderChartOrderLines(const aOrders: TArray<TsgcTraderOrder>;
  const aSymbol: string; const aPending: TsgcTraderChartOrderPendings;
  aPriceDecimals, aQtyDecimals: Integer; aBuyColor, aSellColor: Cardinal;
  const aPositions: TArray<TsgcTraderPosition> = nil)
  : TsgcTraderChartOrderLines;
{ the changes that make the order lines of aCurrent equal to aWanted: removes
  first (lines without an order and duplicates), then updates and adds in the
  order of aWanted. Drawings with other keys are never in the result }
function sgcTraderChartOrderLinesDiff(const aCurrent
  : TArray<TsgcTraderChartLineState>; const aWanted: TsgcTraderChartOrderLines)
  : TsgcTraderChartOrderLineChanges;
{ the drop of an order line at aNewY: snapped to aTick (nearest; no snap when
  aTick is zero), todUnchanged when it equals aOldPrice, todOutOfRange when it
  is not a positive finite price }
function sgcTraderChartOrderDrop(aNewY: Double;
  const aOldPrice, aTick: TsgcTraderDecimal; aDecimals: Integer;
  out aNewPrice: TsgcTraderDecimal): TsgcTraderChartOrderDrop;
{ a command in flight against the account: aFound False when the order is no
  longer open }
function sgcTraderChartOrderPendingState(const aPending
  : TsgcTraderChartOrderPending; aFound: Boolean; const aOrder: TsgcTraderOrder;
  aNowMs: Int64): TsgcTraderChartOrderPendingState;

type
  { an order the chart asks the linked order entry for (phase 5.3b): a
    limit or a stop market at the price under the cursor }
  TsgcTraderChartOrderRequest = record
    Side: TsgcTraderSide;
    OrderType: TsgcTraderOrderType;
    Price: TsgcTraderDecimal;
    Caption: string;
    Enabled: Boolean;
    Hint: string;
  end;

  TsgcTraderChartOrderRequests = TArray<TsgcTraderChartOrderRequest>;

  { the price of a chart order request at the price axis value aY, snapped to
    aTick (nearest; no snap when aTick is zero); False when it is not a
    positive finite price }
function sgcTraderChartRequestPrice(aY: Double; const aTick: TsgcTraderDecimal;
  aDecimals: Integer; out aPrice: TsgcTraderDecimal): Boolean;
{ the plot menu items at aPrice: "Buy limit" and "Sell limit" when aKinds
  lists tokLimit, "Buy stop" and "Sell stop" when it lists tokStopMarket (an
  empty aKinds lists every kind). A buy limit and a sell stop are enabled
  below aLastPrice, a sell limit and a buy stop above it; Hint says why an
  item is disabled }
function sgcTraderChartOrderRequests(const aPrice: TsgcTraderDecimal;
  aDecimals: Integer; aLastPrice: Double; const aKinds: TsgcTraderOrderKinds)
  : TsgcTraderChartOrderRequests;
{ the item of a Ctrl+click: the enabled limit (the passive side of the last
  price); False when no limit is enabled }
function sgcTraderChartNaturalRequest(const aRequests
  : TsgcTraderChartOrderRequests;
  out aRequest: TsgcTraderChartOrderRequest): Boolean;

const
  CS_SGCTRADER_CHART_POSITION_KEY = 'position:';
  CS_SGCTRADER_CHART_LIQ_KEY = 'liq:';
  { the label of the position line follows the price at most 4 times a
    second }
  CS_SGCTRADER_CHART_POSITION_LABEL_MS = 250;

type
  { the position line (phase 5.3c): the entry price of the open position of
    the chart symbol with its unrealized PnL }
  TsgcTraderChartPositionLine = record
    Key: string;
    Text: string;
    Price: TsgcTraderDecimal;
    Color: Cardinal;
  end;

  { the liquidation line: locked, dotted, red }
  TsgcTraderChartLiqLine = record
    Key: string;
    Text: string;
    Price: TsgcTraderDecimal;
  end;

  TsgcTraderChartBracket = (tcbNone, tcbTakeProfit, tcbStopLoss);

  { the drop of a dragged position line: tcbNone when it is less than one
    tick from the entry or not a price }
  TsgcTraderChartBracketDrop = record
    Kind: TsgcTraderChartBracket;
    Price: TsgcTraderDecimal;
    { the PnL of the whole position at Price }
    PnL: Double;
    { False when the trigger is past the last price (it would trigger at
      once); Reason says why }
    Valid: Boolean;
    { the preview label: "TP @ 61000.00  +10.00 USDT" }
    Text: string;
    Reason: string;
  end;

function sgcTraderChartPositionKey(const aSymbol: string): string;
function sgcTraderChartIsPositionKey(const aKey: string): Boolean;
function sgcTraderChartLiqKey(const aSymbol: string): string;
function sgcTraderChartIsLiqKey(const aKey: string): Boolean;
{ the open position of aSymbol (Qty not zero); False when none }
function sgcTraderChartFindPosition(const aPositions
  : TArray<TsgcTraderPosition>; const aSymbol: string;
  out aPosition: TsgcTraderPosition): Boolean;
{ the PnL of aQty (unsigned) of aPosition closed at aPrice, in the settle
  asset }
function sgcTraderChartPositionPnL(const aPosition: TsgcTraderPosition;
  aPrice, aQty: Double): Double;
{ "+12.34", "-3.00", "0.00": two decimals, invariant dot, no sign when it
  rounds to zero }
function sgcTraderChartPnLText(aPnL: Double): string;
{ "Long 0.010 @ 60000.00  uPnL +12.34 USDT (+0.21%)": the PnL at aPrice (the
  mark or the last price; the UnrealizedPnL of the position when aPrice is
  not positive) and its percent of the initial margin (the entry notional
  divided by the leverage, as the account panel; the notional when the
  leverage is unknown); invariant dot }
function sgcTraderChartPositionText(const aPosition: TsgcTraderPosition;
  aPrice: Double; aPriceDecimals, aQtyDecimals: Integer;
  const aAsset: string): string;
{ the position line of aSymbol, coloured by the sign of the rounded PnL;
  False when there is no open position with an entry price }
function sgcTraderChartPositionLineOf(const aPositions
  : TArray<TsgcTraderPosition>; const aSymbol: string; aPrice: Double;
  aPriceDecimals, aQtyDecimals: Integer; const aAsset: string;
  aUpColor, aDownColor, aFlatColor: Cardinal;
  out aLine: TsgcTraderChartPositionLine): Boolean;
{ "Liq. 54321.00"; False when there is no position or its liquidation price
  is not positive }
function sgcTraderChartLiqLineOf(const aPositions: TArray<TsgcTraderPosition>;
  const aSymbol: string; aPriceDecimals: Integer;
  out aLine: TsgcTraderChartLiqLine): Boolean;
{ the drop of the position line at aNewY, snapped to aTick: a take profit on
  the profit side of the entry (above for a long, below for a short), a stop
  loss on the loss side; not Valid when the trigger is past aLastPrice (no
  check when aLastPrice is not positive) }
function sgcTraderChartBracketDrop(const aPosition: TsgcTraderPosition;
  aNewY: Double; const aTick: TsgcTraderDecimal; aDecimals: Integer;
  aLastPrice: Double; const aAsset: string): TsgcTraderChartBracketDrop;
{ True when aKinds lists the kind of the bracket order (tokTakeProfitMarket,
  tokStopMarket); an empty aKinds lists every kind }
function sgcTraderChartBracketAllowed(aKind: TsgcTraderChartBracket;
  const aKinds: TsgcTraderOrderKinds): Boolean;
{ the reduce only take profit market or stop market order that closes the
  whole of aPosition at aTrigger; False for tcbNone, no position or no
  trigger }
function sgcTraderChartBracketOrder(const aPosition: TsgcTraderPosition;
  aKind: TsgcTraderChartBracket; const aTrigger: TsgcTraderDecimal;
  out aOrder: TsgcTraderOrder): Boolean;
{ "TP 0.010 @ 61000.00  +10.00" or "SL 0.010 @ 59000.00  -10.00" for a
  reduce only stop or take profit order that closes aPosition, the PnL of
  its quantity (at most the position size) at aPrice, " (aMarker)" at the
  end when aMarker is not empty; False for any other order }
function sgcTraderChartBracketOrderText(const aOrder: TsgcTraderOrder;
  const aPrice: TsgcTraderDecimal; const aPosition: TsgcTraderPosition;
  aPriceDecimals, aQtyDecimals: Integer; const aMarker: string;
  out aText: string): Boolean;

implementation

const
  CS_PRICE_EPSILON = 1E-9;

function sgcTraderChartOrderKey(const aClientOrderId: string): string;
begin
  Result := CS_SGCTRADER_CHART_ORDER_KEY + aClientOrderId;
end;

function sgcTraderChartIsOrderKey(const aKey: string): Boolean;
begin
  Result := aKey.StartsWith(CS_SGCTRADER_CHART_ORDER_KEY);
end;

function sgcTraderChartOrderIdOfKey(const aKey: string): string;
begin
  if sgcTraderChartIsOrderKey(aKey) then
    Result := Copy(aKey, Length(CS_SGCTRADER_CHART_ORDER_KEY) + 1, MaxInt)
  else
    Result := '';
end;

function sgcTraderChartDrawingSaved(const aKey: string): Boolean;
begin
  Result := not(sgcTraderChartIsOrderKey(aKey) or
    sgcTraderChartIsPositionKey(aKey) or sgcTraderChartIsLiqKey(aKey));
end;

function sgcTraderChartOrderIsOpen(const aOrder: TsgcTraderOrder): Boolean;
begin
  Result := aOrder.Status in [tosNew, tosPartiallyFilled];
end;

function sgcTraderChartOrderIsStop(aType: TsgcTraderOrderType): Boolean;
begin
  Result := aType in [totStopMarket, totStopLimit, totTakeProfitMarket,
    totTakeProfitLimit];
end;

function sgcTraderChartOrderLinePrice(const aOrder: TsgcTraderOrder;
  out aPrice: TsgcTraderDecimal): Boolean;
begin
  if aOrder.OrderType in [totStopMarket, totTakeProfitMarket] then
    aPrice := aOrder.StopPrice
  else
    aPrice := aOrder.Price;
  Result := aPrice.Sign > 0;
end;

function sgcTraderChartOrderCanAmend(const aOrder: TsgcTraderOrder): Boolean;
begin
  Result := sgcTraderChartOrderIsOpen(aOrder) and
    (aOrder.OrderType in [totLimit, totStopLimit, totTakeProfitLimit]) and
    (aOrder.Price.Sign > 0);
end;

function sgcTraderChartOrderText(const aOrder: TsgcTraderOrder;
  const aPrice: TsgcTraderDecimal; aPriceDecimals, aQtyDecimals: Integer;
  const aMarker: string): string;
begin
  if aOrder.Side = tsBuy then
    Result := 'Buy'
  else
    Result := 'Sell';
  if aOrder.OrderType in [totStopMarket, totStopLimit] then
    Result := Result + ' stop'
  else if aOrder.OrderType in [totTakeProfitMarket, totTakeProfitLimit] then
    Result := Result + ' TP';
  Result := Result + ' ' + aOrder.Qty.ToStringScale(aQtyDecimals) + ' @ ' +
    aPrice.ToStringScale(aPriceDecimals);
  if aOrder.FilledQty.Sign > 0 then
    Result := Result + ' (filled ' + aOrder.FilledQty.ToStringScale
      (aQtyDecimals) + ')';
  if aMarker <> '' then
    Result := Result + ' (' + aMarker + ')';
end;

function sgcTraderChartOrderLineOf(const aOrder: TsgcTraderOrder;
  aPending: Pointer; aPriceDecimals, aQtyDecimals: Integer;
  aBuyColor, aSellColor: Cardinal; out aLine: TsgcTraderChartOrderLine)
  : Boolean;
var
  vMarker: string;
  oPending: ^TsgcTraderChartOrderPending;
begin
  aLine := Default (TsgcTraderChartOrderLine);
  Result := sgcTraderChartOrderLinePrice(aOrder, aLine.Price);
  if not Result then
    Exit;
  aLine.ClientOrderId := aOrder.ClientOrderId;
  aLine.Key := sgcTraderChartOrderKey(aOrder.ClientOrderId);
  aLine.Side := aOrder.Side;
  if aOrder.Side = tsBuy then
    aLine.Color := aBuyColor
  else
    aLine.Color := aSellColor;
  aLine.Dashed := sgcTraderChartOrderIsStop(aOrder.OrderType);
  aLine.Amendable := sgcTraderChartOrderCanAmend(aOrder) and (aPending = nil);
  vMarker := '';
  oPending := aPending;
  if oPending <> nil then
  begin
    if oPending^.Command = tocAmend then
    begin
      aLine.Price := oPending^.Price;
      vMarker := CS_SGCTRADER_CHART_ORDER_AMENDING;
    end
    else
      vMarker := CS_SGCTRADER_CHART_ORDER_CANCELLING;
  end;
  aLine.Text := sgcTraderChartOrderText(aOrder, aLine.Price, aPriceDecimals,
    aQtyDecimals, vMarker);
end;

function sgcTraderChartOrderPendingIndex(const aPending
  : TsgcTraderChartOrderPendings; const aClientOrderId: string): Integer;
var
  i: Integer;
begin
  Result := -1;
  for i := 0 to High(aPending) do
    if aPending[i].ClientOrderId = aClientOrderId then
      Exit(i);
end;

function sgcTraderChartOrderLines(const aOrders: TArray<TsgcTraderOrder>;
  const aSymbol: string; const aPending: TsgcTraderChartOrderPendings;
  aPriceDecimals, aQtyDecimals: Integer; aBuyColor, aSellColor: Cardinal;
  const aPositions: TArray<TsgcTraderPosition>): TsgcTraderChartOrderLines;
var
  i, n, p: Integer;
  oPending: Pointer;
  vPosition: TsgcTraderPosition;
  vHasPosition: Boolean;
  vText, vMarker: string;
begin
  SetLength(Result, Length(aOrders));
  n := 0;
  vHasPosition := sgcTraderChartFindPosition(aPositions, aSymbol, vPosition);
  for i := 0 to High(aOrders) do
  begin
    if (aOrders[i].Symbol <> aSymbol) or (aOrders[i].ClientOrderId = '') or
      not sgcTraderChartOrderIsOpen(aOrders[i]) then
      Continue;
    p := sgcTraderChartOrderPendingIndex(aPending, aOrders[i].ClientOrderId);
    if p >= 0 then
      oPending := @aPending[p]
    else
      oPending := nil;
    if sgcTraderChartOrderLineOf(aOrders[i], oPending, aPriceDecimals,
      aQtyDecimals, aBuyColor, aSellColor, Result[n]) then
    begin
      // a reduce only TP or SL of the position reads TP or SL with its PnL
      if vHasPosition then
      begin
        vMarker := '';
        if p >= 0 then
        begin
          if aPending[p].Command = tocAmend then
            vMarker := CS_SGCTRADER_CHART_ORDER_AMENDING
          else
            vMarker := CS_SGCTRADER_CHART_ORDER_CANCELLING;
        end;
        if sgcTraderChartBracketOrderText(aOrders[i], Result[n].Price,
          vPosition, aPriceDecimals, aQtyDecimals, vMarker, vText) then
          Result[n].Text := vText;
      end;
      Inc(n);
    end;
  end;
  SetLength(Result, n);
end;

function DoSamePrice(a, b: Double): Boolean;
begin
  Result := System.Abs(a - b) <= CS_PRICE_EPSILON * Max(1, System.Abs(b));
end;

function sgcTraderChartOrderLinesDiff(const aCurrent
  : TArray<TsgcTraderChartLineState>; const aWanted: TsgcTraderChartOrderLines)
  : TsgcTraderChartOrderLineChanges;
var
  i, j, n, vFound: Integer;
  vSeen: TArray<Boolean>;
  vMatch: TArray<Integer>;

  procedure DoAdd(aAction: TsgcTraderChartOrderLineAction; const aKey: string;
    aLine: Integer);
  begin
    if n > High(Result) then
      SetLength(Result, Length(Result) * 2 + 4);
    Result[n].Action := aAction;
    Result[n].Key := aKey;
    if aLine >= 0 then
      Result[n].Line := aWanted[aLine]
    else
      Result[n].Line := Default (TsgcTraderChartOrderLine);
    Inc(n);
  end;

begin
  Result := nil;
  n := 0;
  SetLength(vSeen, Length(aWanted));
  SetLength(vMatch, Length(aWanted));
  for j := 0 to High(vMatch) do
    vMatch[j] := -1;
  // the removes: order lines without an order, and duplicates of a key
  for i := 0 to High(aCurrent) do
  begin
    if not sgcTraderChartIsOrderKey(aCurrent[i].Key) then
      Continue;
    vFound := -1;
    for j := 0 to High(aWanted) do
      if aWanted[j].Key = aCurrent[i].Key then
      begin
        vFound := j;
        Break;
      end;
    if (vFound < 0) or vSeen[vFound] then
      DoAdd(tolRemove, aCurrent[i].Key, -1)
    else
    begin
      vSeen[vFound] := True;
      vMatch[vFound] := i;
    end;
  end;
  // the updates and the adds
  for j := 0 to High(aWanted) do
  begin
    i := vMatch[j];
    if i < 0 then
      DoAdd(tolAdd, aWanted[j].Key, j)
    else if (aCurrent[i].Text <> aWanted[j].Text) or
      not DoSamePrice(aCurrent[i].Price, aWanted[j].Price.ToDouble) or
      (aCurrent[i].Color <> aWanted[j].Color) or
      (aCurrent[i].Dashed <> aWanted[j].Dashed) or
      (aCurrent[i].Amendable <> aWanted[j].Amendable) then
      DoAdd(tolUpdate, aWanted[j].Key, j);
  end;
  SetLength(Result, n);
end;

function sgcTraderChartOrderDrop(aNewY: Double;
  const aOldPrice, aTick: TsgcTraderDecimal; aDecimals: Integer;
  out aNewPrice: TsgcTraderDecimal): TsgcTraderChartOrderDrop;
var
  vValue: TsgcTraderDecimal;
begin
  aNewPrice := aOldPrice;
  Result := todOutOfRange;
  if IsNan(aNewY) or IsInfinite(aNewY) or (aNewY <= 0) or (aNewY > 1E15) then
    Exit;
  if not TsgcTraderDecimal.TryParse(FloatToStrF(aNewY, ffFixed, 18,
    EnsureRange(aDecimals + 2, 0, 16), TFormatSettings.Invariant), vValue) then
    Exit;
  try
    if aTick.Sign > 0 then
      vValue := vValue.RoundToStep(aTick, trmNearest);
  except
    Exit;
  end;
  if vValue.Sign <= 0 then
    Exit;
  aNewPrice := vValue;
  if vValue = aOldPrice then
    Result := todUnchanged
  else
    Result := todAmend;
end;

function sgcTraderChartOrderPendingState(const aPending
  : TsgcTraderChartOrderPending; aFound: Boolean; const aOrder: TsgcTraderOrder;
  aNowMs: Int64): TsgcTraderChartOrderPendingState;
var
  vPrice: TsgcTraderDecimal;
begin
  if not aFound then
    Exit(topDone);
  if aPending.Command = tocAmend then
  begin
    if sgcTraderChartOrderLinePrice(aOrder, vPrice) and (vPrice = aPending.Price)
    then
      Exit(topDone);
  end
  else if not sgcTraderChartOrderIsOpen(aOrder) then
    Exit(topDone);
  // the broker answered (the order changed) without the result: rejected
  if aOrder.UpdateTime > aPending.UpdateTime then
    Exit(topFailed);
  if aNowMs - aPending.SinceMs >= CS_SGCTRADER_CHART_ORDER_PENDING_MS then
    Result := topFailed
  else
    Result := topWaiting;
end;

function sgcTraderChartRequestPrice(aY: Double; const aTick: TsgcTraderDecimal;
  aDecimals: Integer; out aPrice: TsgcTraderDecimal): Boolean;
begin
  // the drop rule against a zero price: todAmend for every valid price
  Result := sgcTraderChartOrderDrop(aY, TsgcTraderDecimal.Zero, aTick,
    aDecimals, aPrice) = todAmend;
end;

function sgcTraderChartOrderRequests(const aPrice: TsgcTraderDecimal;
  aDecimals: Integer; aLastPrice: Double; const aKinds: TsgcTraderOrderKinds)
  : TsgcTraderChartOrderRequests;
const
  CS_SIDE: array [TsgcTraderSide] of string = ('Buy', 'Sell');
  CS_SIDE_LOWER: array [TsgcTraderSide] of string = ('buy', 'sell');
  CS_KIND: array [Boolean] of string = ('limit', 'stop');
  CS_WHERE: array [Boolean] of string = ('below', 'above');
var
  vList: TsgcTraderChartOrderRequests;
  vPrice: Double;
  vLimit, vStop: Boolean;

  procedure DoAdd(aSide: TsgcTraderSide; aStop: Boolean);
  var
    vItem: TsgcTraderChartOrderRequest;
    vAbove: Boolean;
  begin
    vItem := Default (TsgcTraderChartOrderRequest);
    vItem.Side := aSide;
    if aStop then
      vItem.OrderType := totStopMarket
    else
      vItem.OrderType := totLimit;
    vItem.Price := aPrice;
    vItem.Caption := CS_SIDE[aSide] + ' ' + CS_KIND[aStop] + ' @ ' +
      aPrice.ToStringScale(aDecimals);
    // a buy limit and a sell stop go below the last price, the others above
    vAbove := (aSide = tsSell) <> aStop;
    if not(aLastPrice > 0) then
      vItem.Hint := 'no last price yet'
    else
    begin
      if vAbove then
        vItem.Enabled := vPrice > aLastPrice * (1 + CS_PRICE_EPSILON)
      else
        vItem.Enabled := vPrice < aLastPrice * (1 - CS_PRICE_EPSILON);
      if not vItem.Enabled then
        vItem.Hint := 'a ' + CS_SIDE_LOWER[aSide] + ' ' + CS_KIND[aStop] +
          ' goes ' + CS_WHERE[vAbove] + ' the last price';
    end;
    vList := vList + [vItem];
  end;

begin
  vList := nil;
  vPrice := aPrice.ToDouble;
  vLimit := (aKinds = []) or (tokLimit in aKinds);
  vStop := (aKinds = []) or (tokStopMarket in aKinds);
  if vLimit then
  begin
    DoAdd(tsBuy, False);
    DoAdd(tsSell, False);
  end;
  if vStop then
  begin
    DoAdd(tsBuy, True);
    DoAdd(tsSell, True);
  end;
  Result := vList;
end;

function sgcTraderChartNaturalRequest(const aRequests
  : TsgcTraderChartOrderRequests;
  out aRequest: TsgcTraderChartOrderRequest): Boolean;
var
  i: Integer;
begin
  aRequest := Default (TsgcTraderChartOrderRequest);
  for i := 0 to High(aRequests) do
    if aRequests[i].Enabled and (aRequests[i].OrderType = totLimit) then
    begin
      aRequest := aRequests[i];
      Exit(True);
    end;
  Result := False;
end;

function sgcTraderChartPositionKey(const aSymbol: string): string;
begin
  Result := CS_SGCTRADER_CHART_POSITION_KEY + aSymbol;
end;

function sgcTraderChartIsPositionKey(const aKey: string): Boolean;
begin
  Result := aKey.StartsWith(CS_SGCTRADER_CHART_POSITION_KEY);
end;

function sgcTraderChartLiqKey(const aSymbol: string): string;
begin
  Result := CS_SGCTRADER_CHART_LIQ_KEY + aSymbol;
end;

function sgcTraderChartIsLiqKey(const aKey: string): Boolean;
begin
  Result := aKey.StartsWith(CS_SGCTRADER_CHART_LIQ_KEY);
end;

function sgcTraderChartFindPosition(const aPositions
  : TArray<TsgcTraderPosition>; const aSymbol: string;
  out aPosition: TsgcTraderPosition): Boolean;
var
  i: Integer;
begin
  for i := 0 to High(aPositions) do
    if (aPositions[i].Symbol = aSymbol) and not aPositions[i].Qty.IsZero then
    begin
      aPosition := aPositions[i];
      Exit(True);
    end;
  aPosition := Default (TsgcTraderPosition);
  Result := False;
end;

function sgcTraderChartPositionPnL(const aPosition: TsgcTraderPosition;
  aPrice, aQty: Double): Double;
begin
  Result := (aPrice - aPosition.EntryPrice.ToDouble) * aQty;
  if aPosition.Qty.Sign < 0 then
    Result := -Result;
end;

function sgcTraderChartPnLText(aPnL: Double): string;
begin
  Result := FormatFloat('0.00', System.Abs(aPnL), TFormatSettings.Invariant);
  if Result = '0.00' then
    Exit;
  if aPnL > 0 then
    Result := '+' + Result
  else
    Result := '-' + Result;
end;

function DoPositionPnLAt(const aPosition: TsgcTraderPosition;
  aPrice: Double): Double;
begin
  if aPrice > 0 then
    Result := sgcTraderChartPositionPnL(aPosition, aPrice,
      aPosition.Qty.Abs.ToDouble)
  else
    Result := aPosition.UnrealizedPnL;
end;

function sgcTraderChartPositionText(const aPosition: TsgcTraderPosition;
  aPrice: Double; aPriceDecimals, aQtyDecimals: Integer;
  const aAsset: string): string;
var
  vPnL, vNotional: Double;
begin
  if aPosition.Qty.Sign > 0 then
    Result := 'Long'
  else
    Result := 'Short';
  vPnL := DoPositionPnLAt(aPosition, aPrice);
  Result := Result + ' ' + aPosition.Qty.Abs.ToStringScale(aQtyDecimals) + ' @ '
    + aPosition.EntryPrice.ToStringScale(aPriceDecimals) + '  uPnL ' +
    sgcTraderChartPnLText(vPnL);
  if aAsset <> '' then
    Result := Result + ' ' + aAsset;
  vNotional := aPosition.EntryPrice.ToDouble * aPosition.Qty.Abs.ToDouble;
  if aPosition.Leverage > 0 then
    vNotional := vNotional / aPosition.Leverage;
  if vNotional > 0 then
    Result := Result + ' (' + sgcTraderChartPnLText
      (vPnL / vNotional * 100) + '%)';
end;

function sgcTraderChartPositionLineOf(const aPositions
  : TArray<TsgcTraderPosition>; const aSymbol: string; aPrice: Double;
  aPriceDecimals, aQtyDecimals: Integer; const aAsset: string;
  aUpColor, aDownColor, aFlatColor: Cardinal;
  out aLine: TsgcTraderChartPositionLine): Boolean;
var
  vPosition: TsgcTraderPosition;
  vPnL: string;
begin
  aLine := Default (TsgcTraderChartPositionLine);
  Result := sgcTraderChartFindPosition(aPositions, aSymbol, vPosition) and
    (vPosition.EntryPrice.Sign > 0);
  if not Result then
    Exit;
  aLine.Key := sgcTraderChartPositionKey(aSymbol);
  aLine.Price := vPosition.EntryPrice;
  aLine.Text := sgcTraderChartPositionText(vPosition, aPrice, aPriceDecimals,
    aQtyDecimals, aAsset);
  vPnL := sgcTraderChartPnLText(DoPositionPnLAt(vPosition, aPrice));
  if vPnL.StartsWith('+') then
    aLine.Color := aUpColor
  else if vPnL.StartsWith('-') then
    aLine.Color := aDownColor
  else
    aLine.Color := aFlatColor;
end;

function sgcTraderChartLiqLineOf(const aPositions: TArray<TsgcTraderPosition>;
  const aSymbol: string; aPriceDecimals: Integer;
  out aLine: TsgcTraderChartLiqLine): Boolean;
var
  vPosition: TsgcTraderPosition;
begin
  aLine := Default (TsgcTraderChartLiqLine);
  Result := sgcTraderChartFindPosition(aPositions, aSymbol, vPosition) and
    (vPosition.LiquidationPrice.Sign > 0);
  if not Result then
    Exit;
  aLine.Key := sgcTraderChartLiqKey(aSymbol);
  aLine.Price := vPosition.LiquidationPrice;
  aLine.Text := 'Liq. ' + vPosition.LiquidationPrice.ToStringScale
    (aPriceDecimals);
end;

function DoFormatPrice(aValue: Double; aDecimals: Integer): string;
begin
  if aDecimals > 0 then
    Result := FormatFloat('0.' + StringOfChar('0', aDecimals), aValue,
      TFormatSettings.Invariant)
  else
    Result := FormatFloat('0', aValue, TFormatSettings.Invariant);
end;

function sgcTraderChartBracketDrop(const aPosition: TsgcTraderPosition;
  aNewY: Double; const aTick: TsgcTraderDecimal; aDecimals: Integer;
  aLastPrice: Double; const aAsset: string): TsgcTraderChartBracketDrop;
var
  vPrice: TsgcTraderDecimal;
  vLong: Boolean;
  vName: string;
begin
  Result := Default (TsgcTraderChartBracketDrop);
  if aPosition.Qty.IsZero or (aPosition.EntryPrice.Sign <= 0) or
    not sgcTraderChartRequestPrice(aNewY, aTick, aDecimals, vPrice) then
    Exit;
  // less than one tick from the entry: unchanged
  if aTick.Sign > 0 then
  begin
    if (vPrice - aPosition.EntryPrice).Abs < aTick then
      Exit;
  end
  else if vPrice = aPosition.EntryPrice then
    Exit;
  vLong := aPosition.Qty.Sign > 0;
  if vLong = (vPrice > aPosition.EntryPrice) then
  begin
    Result.Kind := tcbTakeProfit;
    vName := 'TP';
  end
  else
  begin
    Result.Kind := tcbStopLoss;
    vName := 'SL';
  end;
  Result.Price := vPrice;
  Result.PnL := sgcTraderChartPositionPnL(aPosition, vPrice.ToDouble,
    aPosition.Qty.Abs.ToDouble);
  Result.Text := vName + ' @ ' + vPrice.ToStringScale(aDecimals) + '  ' +
    sgcTraderChartPnLText(Result.PnL);
  if aAsset <> '' then
    Result.Text := Result.Text + ' ' + aAsset;
  // a long TP and a short SL trigger above the last price, the others below
  Result.Valid := True;
  if aLastPrice > 0 then
  begin
    if vLong = (Result.Kind = tcbTakeProfit) then
      Result.Valid := vPrice.ToDouble > aLastPrice
    else
      Result.Valid := vPrice.ToDouble < aLastPrice;
  end;
  if not Result.Valid then
  begin
    Result.Reason := 'The ' + vName + ' at ' + vPrice.ToStringScale(aDecimals) +
      ' is past the last price ' + DoFormatPrice(aLastPrice, aDecimals) +
      ': it would trigger at once.';
    Result.Text := Result.Text + '  (past the last price)';
  end;
end;

function sgcTraderChartBracketAllowed(aKind: TsgcTraderChartBracket;
  const aKinds: TsgcTraderOrderKinds): Boolean;
begin
  case aKind of
    tcbTakeProfit:
      Result := (aKinds = []) or (tokTakeProfitMarket in aKinds);
    tcbStopLoss:
      Result := (aKinds = []) or (tokStopMarket in aKinds);
  else
    Result := False;
  end;
end;

function sgcTraderChartBracketOrder(const aPosition: TsgcTraderPosition;
  aKind: TsgcTraderChartBracket; const aTrigger: TsgcTraderDecimal;
  out aOrder: TsgcTraderOrder): Boolean;
begin
  aOrder := Default (TsgcTraderOrder);
  Result := (aKind <> tcbNone) and not aPosition.Qty.IsZero and
    (aTrigger.Sign > 0);
  if not Result then
    Exit;
  aOrder.Symbol := aPosition.Symbol;
  if aPosition.Qty.Sign > 0 then
    aOrder.Side := tsSell
  else
    aOrder.Side := tsBuy;
  if aKind = tcbTakeProfit then
    aOrder.OrderType := totTakeProfitMarket
  else
    aOrder.OrderType := totStopMarket;
  aOrder.TimeInForce := ttfGTC;
  aOrder.Price := TsgcTraderDecimal.Zero;
  aOrder.StopPrice := aTrigger;
  aOrder.Qty := aPosition.Qty.Abs;
  aOrder.FilledQty := TsgcTraderDecimal.Zero;
  aOrder.ReduceOnly := True;
end;

function sgcTraderChartBracketOrderText(const aOrder: TsgcTraderOrder;
  const aPrice: TsgcTraderDecimal; const aPosition: TsgcTraderPosition;
  aPriceDecimals, aQtyDecimals: Integer; const aMarker: string;
  out aText: string): Boolean;
var
  vQty: TsgcTraderDecimal;
begin
  aText := '';
  Result := aOrder.ReduceOnly and sgcTraderChartOrderIsStop(aOrder.OrderType)
    and (aOrder.Symbol = aPosition.Symbol) and not aPosition.Qty.IsZero and
    (aPosition.EntryPrice.Sign > 0) and
    ((aPosition.Qty.Sign > 0) = (aOrder.Side = tsSell));
  if not Result then
    Exit;
  if aOrder.OrderType in [totTakeProfitMarket, totTakeProfitLimit] then
    aText := 'TP'
  else
    aText := 'SL';
  vQty := aOrder.Qty;
  if vQty > aPosition.Qty.Abs then
    vQty := aPosition.Qty.Abs;
  aText := aText + ' ' + aOrder.Qty.ToStringScale(aQtyDecimals) + ' @ ' +
    aPrice.ToStringScale(aPriceDecimals) + '  ' + sgcTraderChartPnLText
    (sgcTraderChartPositionPnL(aPosition, aPrice.ToDouble, vQty.ToDouble));
  if aMarker <> '' then
    aText := aText + ' (' + aMarker + ')';
end;

end.
