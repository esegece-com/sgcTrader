{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Main_Logic;

{$I sgcVer.inc}
// The routing rules of the main window, without VCL: the default source of
// a panel that has no symbol from its link or the user, the order entry a
// price picked on the order book goes to, and the keys a focused chart keeps.

interface

uses
  System.SysUtils, System.Classes, System.UITypes,
  // sgc
  sgcTrader_Broker, sgcTrader_Hub;

type
  { what an order asked on a chart does: no order entry on its link (a
    toast), the ticket prefilled, or prefilled and sent (chart one click
    trading) }
  TsgcTraderChartRequestAction = (tcaNoEntry, tcaPrefill, tcaSubmit);
  { the Lock trading command: no active broker, ask the user, the user said
    no, or run the kill switch }
  TsgcTraderLockStep = (tlsNoBroker, tlsAsk, tlsCancelled, tlsLock);

  { True when a broker with aCaps lists spot pairs: spot, or no perps either }
function sgcTraderHasSpot(const aCaps: TsgcTraderBrokerCapabilities): Boolean;
{ the default symbol on a broker with aCaps: the first default spot pair, or
  the first USDT perp for a broker with perps and no spot }
function sgcTraderPanelDefaultSymbol(const aCaps
  : TsgcTraderBrokerCapabilities): string;
{ the source of a panel without a symbol of its own: the active broker of
  aHub and its default symbol; False without a broker. UI thread only }
function sgcTraderPanelDefaultSource(aHub: TsgcTraderHub;
  out aBrokerKey, aSymbol: string): Boolean;
{ True when a price picked on the panel (aFromLink, aFromKey, aFromSymbol)
  goes to the order entry (aToLink, aToKey, aToSymbol): the same link colour
  and the same broker and symbol }
function sgcTraderPricePickRoutes(aFromLink: TsgcTraderLinkColor;
  const aFromKey, aFromSymbol: string; aToLink: TsgcTraderLinkColor;
  const aToKey, aToSymbol: string): Boolean;
{ True when aKey belongs to a focused chart and must not run a keymap
  command: Del (deletes the selected drawing) and Esc (cancels a drawing or a
  drag, disarms a tool), without Shift, Ctrl or Alt }
function sgcTraderChartOwnsKey(aKey: Word; aShift: TShiftState;
  aChartFocused: Boolean): Boolean;
{ the action of a chart order request: aEntryFound, an order entry on the
  link of the chart (sgcTraderPricePickRoutes); aOneClick, the setting
  "Chart one click trading" }
function sgcTraderChartRequestAction(aEntryFound, aOneClick: Boolean)
  : TsgcTraderChartRequestAction;
{ the step of the Lock trading command on aBrokerKey: tlsAsk until the user
  was asked (aAsked), then tlsLock when aConfirmed, else tlsCancelled }
function sgcTraderLockStep(const aBrokerKey: string;
  aAsked, aConfirmed: Boolean): TsgcTraderLockStep;
{ the toast after Hub.KillSwitch on aBrokerKey: True (success) when accepted }
function sgcTraderLockResultText(const aBrokerKey: string;
  const aResult: TsgcTraderHubResult; out aTitle, aText: string): Boolean;
{ the send path of the order entry ticket and of the trading commands:
  aSend(False) first; when the hub asks for a confirmation (hrConfirm)
  aConfirm gets its reason and only a yes sends again with aSend(True).
  aDeclined when the user said no (the hrConfirm result is returned) }
function sgcTraderSendConfirmed(const aSend
  : TFunc<Boolean, TsgcTraderHubResult>; const aConfirm: TFunc<string, Boolean>;
  out aDeclined: Boolean): TsgcTraderHubResult;
{ True when aBrokerKey is live and trading is allowed and not locked: the
  trading commands are enabled }
function sgcTraderTradingLive(aHub: TsgcTraderHub;
  const aBrokerKey: string): Boolean;

implementation

uses
  sgcTrader_UI_Watchlist_Logic;

function sgcTraderHasSpot(const aCaps: TsgcTraderBrokerCapabilities): Boolean;
begin
  Result := (bcSpot in aCaps) or not(bcLinearPerp in aCaps);
end;

function sgcTraderPanelDefaultSymbol(const aCaps
  : TsgcTraderBrokerCapabilities): string;
begin
  Result := sgcTraderDefaultSymbol(sgcTraderHasSpot(aCaps));
end;

function sgcTraderPanelDefaultSource(aHub: TsgcTraderHub;
  out aBrokerKey, aSymbol: string): Boolean;
begin
  aBrokerKey := '';
  aSymbol := '';
  if aHub <> nil then
    aBrokerKey := aHub.ActiveBroker;
  Result := aBrokerKey <> '';
  if Result then
    aSymbol := sgcTraderPanelDefaultSymbol(aHub.Capabilities(aBrokerKey));
end;

function sgcTraderPricePickRoutes(aFromLink: TsgcTraderLinkColor;
  const aFromKey, aFromSymbol: string; aToLink: TsgcTraderLinkColor;
  const aToKey, aToSymbol: string): Boolean;
begin
  Result := (aFromLink = aToLink) and (aFromKey <> '') and (aFromSymbol <> '')
    and SameText(aFromKey, aToKey) and SameText(aFromSymbol, aToSymbol);
end;

function sgcTraderChartOwnsKey(aKey: Word; aShift: TShiftState;
  aChartFocused: Boolean): Boolean;
begin
  Result := aChartFocused and ((aKey = vkDelete) or (aKey = vkEscape)) and
    (aShift * [ssShift, ssCtrl, ssAlt] = []);
end;

function sgcTraderChartRequestAction(aEntryFound, aOneClick: Boolean)
  : TsgcTraderChartRequestAction;
begin
  if not aEntryFound then
    Result := tcaNoEntry
  else if aOneClick then
    Result := tcaSubmit
  else
    Result := tcaPrefill;
end;

function sgcTraderLockStep(const aBrokerKey: string;
  aAsked, aConfirmed: Boolean): TsgcTraderLockStep;
begin
  if aBrokerKey = '' then
    Result := tlsNoBroker
  else if not aAsked then
    Result := tlsAsk
  else if aConfirmed then
    Result := tlsLock
  else
    Result := tlsCancelled;
end;

function sgcTraderLockResultText(const aBrokerKey: string;
  const aResult: TsgcTraderHubResult; out aTitle, aText: string): Boolean;
begin
  Result := aResult.Accepted;
  if Result then
  begin
    aTitle := 'Trading locked';
    aText := 'Orders of ' + aBrokerKey + ' cancelled, new orders blocked ' +
      'until Unlock trading';
  end
  else
  begin
    aTitle := 'Lock trading';
    aText := aResult.Reason;
    if aText = '' then
      aText := 'The kill switch was refused on ' + aBrokerKey;
  end;
end;

function sgcTraderSendConfirmed(const aSend
  : TFunc<Boolean, TsgcTraderHubResult>; const aConfirm: TFunc<string, Boolean>;
  out aDeclined: Boolean): TsgcTraderHubResult;
begin
  aDeclined := False;
  Result := aSend(False);
  if Result.Refusal = hrConfirm then
  begin
    if not aConfirm(Result.Reason) then
    begin
      aDeclined := True;
      Exit;
    end;
    Result := aSend(True);
  end;
end;

function sgcTraderTradingLive(aHub: TsgcTraderHub;
  const aBrokerKey: string): Boolean;
var
  vVersion: Int64;
  vStatus: TsgcTraderHubStatus;
begin
  vVersion := 0;
  Result := (aHub <> nil) and (aBrokerKey <> '') and
    aHub.TryReadStatus(aBrokerKey, vVersion, vStatus) and
    vStatus.TradingAllowed and not vStatus.TradingLocked;
end;

end.
