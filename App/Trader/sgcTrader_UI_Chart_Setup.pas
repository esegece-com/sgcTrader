{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Chart_Setup;

{$I sgcVer.inc}
{ The setup of a chart panel (phase 4.1b), no VCL: the indicators with their
  parameters, defaults and validation, the pane of each indicator (overlay on
  the price pane or a pane of its own), the setup as JSON, and the width
  estimate of the last value tag on the price axis. }

interface

uses
  System.SysUtils, System.Math, System.JSON, System.Generics.Collections,
  // sgc
  sgcTrader_Candles, sgcTrader_UI_Chart_Logic;

type
  TsgcTraderChartIndicatorKind = (tciSMA, tciEMA, tciWMA, tciBollinger, tciVWAP,
    tciRSI, tciMACD, tciStochastic, tciATR);

  { the parameters of one indicator. Period: SMA, EMA, WMA, Bollinger, RSI,
    ATR period and the Stochastic %K period; Fast, Slow: MACD; Signal: MACD
    signal and Stochastic %D period; Smoothing: Stochastic %K smoothing;
    Deviations: Bollinger. Fields a kind does not use keep their default }
  TsgcTraderChartIndicator = record
    Kind: TsgcTraderChartIndicatorKind;
    Period: Integer;
    Fast: Integer;
    Slow: Integer;
    Signal: Integer;
    Smoothing: Integer;
    Deviations: Double;
  end;

  TsgcTraderChartIndicators = TArray<TsgcTraderChartIndicator>;

  { what a chart panel keeps between runs }
  TsgcTraderChartSetup = record
    Interval: TsgcTraderInterval;
    ChartType: TsgcTraderChartType;
    Indicators: TsgcTraderChartIndicators;
  end;

const
  CS_SGCTRADER_CHART_SETUP_VERSION = 1;
  { active indicators per chart, and of them in panes of their own }
  CS_SGCTRADER_CHART_MAX_INDICATORS = 8;
  CS_SGCTRADER_CHART_MAX_PANES = 4;
  CS_SGCTRADER_CHART_MAX_PERIOD = 500;
  CS_SGCTRADER_CHART_MIN_DEVIATIONS = 0.1;
  CS_SGCTRADER_CHART_MAX_DEVIATIONS = 10;
  { pane heights in percent: the volume pane, an indicator pane at most,
    and the price pane at least }
  CS_SGCTRADER_CHART_VOLUME_PERCENT = 15;
  CS_SGCTRADER_CHART_PANE_PERCENT = 18;
  CS_SGCTRADER_CHART_PRICE_MIN_PERCENT = 40;
  { the last value tag of sgcCharts: bold 11 px text plus 8 px padding }
  CS_SGCTRADER_CHART_TAG_DIGIT_PX = 6.6;
  CS_SGCTRADER_CHART_TAG_DOT_PX = 3.2;
  CS_SGCTRADER_CHART_TAG_PAD_PX = 8;

function sgcTraderChartIndicatorDefault(aKind: TsgcTraderChartIndicatorKind)
  : TsgcTraderChartIndicator;
{ short id used in the JSON: sma, ema, wma, bb, vwap, rsi, macd, stoch, atr }
function sgcTraderChartIndicatorId(aKind: TsgcTraderChartIndicatorKind): string;
function sgcTraderChartIndicatorFromId(const aId: string;
  out aKind: TsgcTraderChartIndicatorKind): Boolean;
{ the name in the picker }
function sgcTraderChartIndicatorName
  (aKind: TsgcTraderChartIndicatorKind): string;
{ the legend text with the parameters, e.g. 'EMA 20', 'BB 20 2' }
function sgcTraderChartIndicatorCaption(const aIndicator
  : TsgcTraderChartIndicator): string;
{ True when drawn over the price pane, False when in a pane of its own }
function sgcTraderChartIndicatorOverlay
  (aKind: TsgcTraderChartIndicatorKind): Boolean;
{ the editable parameters of a kind (0..3) and their names }
function sgcTraderChartIndicatorParamCount
  (aKind: TsgcTraderChartIndicatorKind): Integer;
function sgcTraderChartIndicatorParamName(aKind: TsgcTraderChartIndicatorKind;
  aIndex: Integer): string;
{ valid range of a parameter; aDecimals 0 for the periods }
procedure sgcTraderChartIndicatorParamRange(aKind: TsgcTraderChartIndicatorKind;
  aIndex: Integer; out aMin, aMax: Double; out aDecimals: Integer);
function sgcTraderChartIndicatorGetParam(const aIndicator
  : TsgcTraderChartIndicator; aIndex: Integer): Double;
procedure sgcTraderChartIndicatorSetParam(var aIndicator
  : TsgcTraderChartIndicator; aIndex: Integer; const aValue: Double);
{ False with the reason when a parameter is out of range }
function sgcTraderChartIndicatorValidate(const aIndicator
  : TsgcTraderChartIndicator; out aReason: string): Boolean;
{ False with the reason when one more indicator of aKind does not fit }
function sgcTraderChartCanAdd(const aIndicators: TsgcTraderChartIndicators;
  aKind: TsgcTraderChartIndicatorKind; out aReason: string): Boolean;
{ the pane heights in percent for aPanes indicator panes }
procedure sgcTraderChartPaneHeights(aPanes: Integer;
  out aPrice, aEach, aVolume: Double);
function sgcTraderChartSetupDefault: TsgcTraderChartSetup;
function sgcTraderChartSetupToJSON(const aSetup: TsgcTraderChartSetup): string;
{ False when aJSON is not a setup object. An unknown interval or chart type
  keeps the default; an unknown or invalid indicator is skipped, and so are
  the ones past the limits }
function sgcTraderChartSetupFromJSON(const aJSON: string;
  out aSetup: TsgcTraderChartSetup): Boolean;
{ the file name of a panel setup: the panel key lowercase, letters and
  digits kept, every other run of characters an underscore, '.json' }
function sgcTraderChartSetupFileName(const aPanelKey: string): string;
{ estimated width in pixels of the last value tag showing aText }
function sgcTraderChartTagWidth(const aText: string; aScale: Double): Double;
{ the right margin of the chart so a tag of aTagWidth fits beside a price
  axis band of aAxisWidth; aBase when it already fits }
function sgcTraderChartRightMargin(const aTagWidth, aAxisWidth: Double;
  aBase: Integer): Integer;

implementation

const
  CS_IDS: array [TsgcTraderChartIndicatorKind] of string = ('sma', 'ema', 'wma',
    'bb', 'vwap', 'rsi', 'macd', 'stoch', 'atr');
  CS_NAMES: array [TsgcTraderChartIndicatorKind] of string = ('SMA', 'EMA',
    'WMA', 'Bollinger', 'VWAP', 'RSI', 'MACD', 'Stochastic', 'ATR');
  CS_SHORT: array [TsgcTraderChartIndicatorKind] of string = ('SMA', 'EMA',
    'WMA', 'BB', 'VWAP', 'RSI', 'MACD', 'Stoch', 'ATR');
  CS_TYPE_IDS: array [TsgcTraderChartType] of string = ('candles', 'ohlc',
    'line', 'heikinashi');

var
  gInvariant: TFormatSettings;

function sgcTraderChartIndicatorDefault(aKind: TsgcTraderChartIndicatorKind)
  : TsgcTraderChartIndicator;
begin
  Result.Kind := aKind;
  Result.Period := 20;
  Result.Fast := 12;
  Result.Slow := 26;
  Result.Signal := 9;
  Result.Smoothing := 3;
  Result.Deviations := 2;
  case aKind of
    tciRSI, tciATR:
      Result.Period := 14;
    tciStochastic:
      begin
        Result.Period := 14;
        Result.Signal := 3;
      end;
  end;
end;

function sgcTraderChartIndicatorId(aKind: TsgcTraderChartIndicatorKind): string;
begin
  Result := CS_IDS[aKind];
end;

function sgcTraderChartIndicatorFromId(const aId: string;
  out aKind: TsgcTraderChartIndicatorKind): Boolean;
var
  k: TsgcTraderChartIndicatorKind;
begin
  Result := False;
  aKind := tciSMA;
  for k := Low(TsgcTraderChartIndicatorKind)
    to High(TsgcTraderChartIndicatorKind) do
    if SameText(CS_IDS[k], aId) then
    begin
      aKind := k;
      Exit(True);
    end;
end;

function sgcTraderChartIndicatorName
  (aKind: TsgcTraderChartIndicatorKind): string;
begin
  Result := CS_NAMES[aKind];
end;

function DoFormatDeviations(const aValue: Double): string;
begin
  Result := FormatFloat('0.##', aValue, gInvariant);
end;

function sgcTraderChartIndicatorCaption(const aIndicator
  : TsgcTraderChartIndicator): string;
begin
  Result := CS_SHORT[aIndicator.Kind];
  case aIndicator.Kind of
    tciSMA, tciEMA, tciWMA, tciRSI, tciATR:
      Result := Result + ' ' + IntToStr(aIndicator.Period);
    tciBollinger:
      Result := Result + ' ' + IntToStr(aIndicator.Period) + ' ' +
        DoFormatDeviations(aIndicator.Deviations);
    tciMACD:
      Result := Result + ' ' + IntToStr(aIndicator.Fast) + ' ' +
        IntToStr(aIndicator.Slow) + ' ' + IntToStr(aIndicator.Signal);
    tciStochastic:
      Result := Result + ' ' + IntToStr(aIndicator.Period) + ' ' +
        IntToStr(aIndicator.Smoothing) + ' ' + IntToStr(aIndicator.Signal);
  end;
end;

function sgcTraderChartIndicatorOverlay
  (aKind: TsgcTraderChartIndicatorKind): Boolean;
begin
  Result := aKind in [tciSMA, tciEMA, tciWMA, tciBollinger, tciVWAP];
end;

function sgcTraderChartIndicatorParamCount
  (aKind: TsgcTraderChartIndicatorKind): Integer;
begin
  case aKind of
    tciVWAP:
      Result := 0;
    tciBollinger:
      Result := 2;
    tciMACD, tciStochastic:
      Result := 3;
  else
    Result := 1;
  end;
end;

function sgcTraderChartIndicatorParamName(aKind: TsgcTraderChartIndicatorKind;
  aIndex: Integer): string;
begin
  Result := '';
  if (aIndex < 0) or (aIndex >= sgcTraderChartIndicatorParamCount(aKind)) then
    Exit;
  case aKind of
    tciBollinger:
      if aIndex = 0 then
        Result := 'Period'
      else
        Result := 'Deviation';
    tciMACD:
      case aIndex of
        0:
          Result := 'Fast';
        1:
          Result := 'Slow';
      else
        Result := 'Signal';
      end;
    tciStochastic:
      case aIndex of
        0:
          Result := '%K';
        1:
          Result := 'Smooth';
      else
        Result := '%D';
      end;
  else
    Result := 'Period';
  end;
end;

procedure sgcTraderChartIndicatorParamRange(aKind: TsgcTraderChartIndicatorKind;
  aIndex: Integer; out aMin, aMax: Double; out aDecimals: Integer);
begin
  aMin := 1;
  aMax := CS_SGCTRADER_CHART_MAX_PERIOD;
  aDecimals := 0;
  case aKind of
    tciBollinger:
      if aIndex = 0 then
        aMin := 2
      else
      begin
        aMin := CS_SGCTRADER_CHART_MIN_DEVIATIONS;
        aMax := CS_SGCTRADER_CHART_MAX_DEVIATIONS;
        aDecimals := 1;
      end;
    tciRSI:
      aMin := 2;
  end;
end;

function sgcTraderChartIndicatorGetParam(const aIndicator
  : TsgcTraderChartIndicator; aIndex: Integer): Double;
begin
  Result := 0;
  case aIndicator.Kind of
    tciVWAP:
      ;
    tciBollinger:
      if aIndex = 0 then
        Result := aIndicator.Period
      else if aIndex = 1 then
        Result := aIndicator.Deviations;
    tciMACD:
      case aIndex of
        0:
          Result := aIndicator.Fast;
        1:
          Result := aIndicator.Slow;
        2:
          Result := aIndicator.Signal;
      end;
    tciStochastic:
      case aIndex of
        0:
          Result := aIndicator.Period;
        1:
          Result := aIndicator.Smoothing;
        2:
          Result := aIndicator.Signal;
      end;
  else
    if aIndex = 0 then
      Result := aIndicator.Period;
  end;
end;

procedure sgcTraderChartIndicatorSetParam(var aIndicator
  : TsgcTraderChartIndicator; aIndex: Integer; const aValue: Double);
var
  v: Integer;
begin
  v := Round(aValue);
  case aIndicator.Kind of
    tciVWAP:
      ;
    tciBollinger:
      if aIndex = 0 then
        aIndicator.Period := v
      else if aIndex = 1 then
        aIndicator.Deviations := aValue;
    tciMACD:
      case aIndex of
        0:
          aIndicator.Fast := v;
        1:
          aIndicator.Slow := v;
        2:
          aIndicator.Signal := v;
      end;
    tciStochastic:
      case aIndex of
        0:
          aIndicator.Period := v;
        1:
          aIndicator.Smoothing := v;
        2:
          aIndicator.Signal := v;
      end;
  else
    if aIndex = 0 then
      aIndicator.Period := v;
  end;
end;

function sgcTraderChartIndicatorValidate(const aIndicator
  : TsgcTraderChartIndicator; out aReason: string): Boolean;
var
  i: Integer;
  vMin, vMax, vValue: Double;
  vDecimals: Integer;
begin
  aReason := '';
  for i := 0 to sgcTraderChartIndicatorParamCount(aIndicator.Kind) - 1 do
  begin
    sgcTraderChartIndicatorParamRange(aIndicator.Kind, i, vMin, vMax,
      vDecimals);
    vValue := sgcTraderChartIndicatorGetParam(aIndicator, i);
    if IsNan(vValue) or (vValue < vMin) or (vValue > vMax) then
    begin
      aReason := sgcTraderChartIndicatorParamName(aIndicator.Kind, i) +
        ' must be between ' + FormatFloat('0.##', vMin, gInvariant) + ' and ' +
        FormatFloat('0.##', vMax, gInvariant);
      Exit(False);
    end;
  end;
  if (aIndicator.Kind = tciMACD) and (aIndicator.Fast >= aIndicator.Slow) then
  begin
    aReason := 'Fast must be lower than Slow';
    Exit(False);
  end;
  Result := True;
end;

function DoPaneCount(const aIndicators: TsgcTraderChartIndicators): Integer;
var
  i: Integer;
begin
  Result := 0;
  for i := 0 to High(aIndicators) do
    if not sgcTraderChartIndicatorOverlay(aIndicators[i].Kind) then
      Inc(Result);
end;

function sgcTraderChartCanAdd(const aIndicators: TsgcTraderChartIndicators;
  aKind: TsgcTraderChartIndicatorKind; out aReason: string): Boolean;
begin
  aReason := '';
  if Length(aIndicators) >= CS_SGCTRADER_CHART_MAX_INDICATORS then
    aReason := 'At most ' + IntToStr(CS_SGCTRADER_CHART_MAX_INDICATORS) +
      ' indicators per chart'
  else if not sgcTraderChartIndicatorOverlay(aKind) and
    (DoPaneCount(aIndicators) >= CS_SGCTRADER_CHART_MAX_PANES) then
    aReason := 'At most ' + IntToStr(CS_SGCTRADER_CHART_MAX_PANES) +
      ' indicator panes per chart';
  Result := aReason = '';
end;

procedure sgcTraderChartPaneHeights(aPanes: Integer;
  out aPrice, aEach, aVolume: Double);
begin
  aVolume := CS_SGCTRADER_CHART_VOLUME_PERCENT;
  aEach := 0;
  if aPanes > 0 then
    aEach := Min(CS_SGCTRADER_CHART_PANE_PERCENT,
      (100 - CS_SGCTRADER_CHART_VOLUME_PERCENT -
      CS_SGCTRADER_CHART_PRICE_MIN_PERCENT) / aPanes)
  else
    aPanes := 0;
  aPrice := 100 - aVolume - aEach * aPanes;
end;

function sgcTraderChartSetupDefault: TsgcTraderChartSetup;
begin
  Result.Interval := ti1m;
  Result.ChartType := tctCandles;
  Result.Indicators := nil;
end;

function sgcTraderChartSetupToJSON(const aSetup: TsgcTraderChartSetup): string;
var
  i: Integer;
  vItem: string;
  vInd: TsgcTraderChartIndicator;
begin
  Result := '{"version":' + IntToStr(CS_SGCTRADER_CHART_SETUP_VERSION) +
    ',"interval":"' + sgcTraderChartIntervalCaption(aSetup.Interval) +
    '","chartType":"' + CS_TYPE_IDS[aSetup.ChartType] + '","indicators":[';
  for i := 0 to High(aSetup.Indicators) do
  begin
    vInd := aSetup.Indicators[i];
    vItem := '{"kind":"' + CS_IDS[vInd.Kind] + '"';
    case vInd.Kind of
      tciSMA, tciEMA, tciWMA, tciRSI, tciATR:
        vItem := vItem + ',"period":' + IntToStr(vInd.Period);
      tciBollinger:
        vItem := vItem + ',"period":' + IntToStr(vInd.Period) + ',"deviations":'
          + FormatFloat('0.####', vInd.Deviations, gInvariant);
      tciMACD:
        vItem := vItem + ',"fast":' + IntToStr(vInd.Fast) + ',"slow":' +
          IntToStr(vInd.Slow) + ',"signal":' + IntToStr(vInd.Signal);
      tciStochastic:
        vItem := vItem + ',"period":' + IntToStr(vInd.Period) + ',"smoothing":'
          + IntToStr(vInd.Smoothing) + ',"signal":' + IntToStr(vInd.Signal);
    end;
    if i > 0 then
      Result := Result + ',';
    Result := Result + vItem + '}';
  end;
  Result := Result + ']}';
end;

function DoReadInt(aObject: TJSONObject; const aName: string;
  aDefault: Integer): Integer;
var
  oValue: TJSONValue;
begin
  Result := aDefault;
  oValue := aObject.GetValue(aName);
  if oValue is TJSONNumber then
    Result := Round(EnsureRange(TJSONNumber(oValue).AsDouble, -MaxInt, MaxInt));
end;

function DoReadDouble(aObject: TJSONObject; const aName: string;
  const aDefault: Double): Double;
var
  oValue: TJSONValue;
begin
  Result := aDefault;
  oValue := aObject.GetValue(aName);
  if oValue is TJSONNumber then
    Result := TJSONNumber(oValue).AsDouble;
end;

function DoReadString(aObject: TJSONObject; const aName: string): string;
var
  oValue: TJSONValue;
begin
  Result := '';
  oValue := aObject.GetValue(aName);
  if oValue is TJSONString then
    Result := TJSONString(oValue).Value;
end;

function sgcTraderChartSetupFromJSON(const aJSON: string;
  out aSetup: TsgcTraderChartSetup): Boolean;
var
  oRoot: TJSONValue;
  oObject, oItem: TJSONObject;
  oArray: TJSONArray;
  vText, vReason: string;
  i: Integer;
  t: TsgcTraderChartType;
  vKind: TsgcTraderChartIndicatorKind;
  vInd: TsgcTraderChartIndicator;
begin
  aSetup := sgcTraderChartSetupDefault;
  Result := False;
  try
    oRoot := TJSONObject.ParseJSONValue(aJSON);
  except
    oRoot := nil;
  end;
  if not(oRoot is TJSONObject) then
  begin
    oRoot.Free;
    Exit;
  end;
  try
    oObject := TJSONObject(oRoot);
    Result := True;
    vText := DoReadString(oObject, 'interval');
    for i := Low(CS_SGCTRADER_CHART_INTERVALS)
      to High(CS_SGCTRADER_CHART_INTERVALS) do
      if sgcTraderChartIntervalCaption(CS_SGCTRADER_CHART_INTERVALS[i]) = vText
      then
        aSetup.Interval := CS_SGCTRADER_CHART_INTERVALS[i];
    vText := DoReadString(oObject, 'chartType');
    for t := Low(TsgcTraderChartType) to High(TsgcTraderChartType) do
      if SameText(CS_TYPE_IDS[t], vText) then
        aSetup.ChartType := t;
    if not(oObject.GetValue('indicators') is TJSONArray) then
      Exit;
    oArray := TJSONArray(oObject.GetValue('indicators'));
    for i := 0 to oArray.Count - 1 do
    begin
      if not(oArray.Items[i] is TJSONObject) then
        Continue;
      oItem := TJSONObject(oArray.Items[i]);
      if not sgcTraderChartIndicatorFromId(DoReadString(oItem, 'kind'), vKind)
      then
        Continue;
      vInd := sgcTraderChartIndicatorDefault(vKind);
      vInd.Period := DoReadInt(oItem, 'period', vInd.Period);
      vInd.Fast := DoReadInt(oItem, 'fast', vInd.Fast);
      vInd.Slow := DoReadInt(oItem, 'slow', vInd.Slow);
      vInd.Signal := DoReadInt(oItem, 'signal', vInd.Signal);
      vInd.Smoothing := DoReadInt(oItem, 'smoothing', vInd.Smoothing);
      vInd.Deviations := DoReadDouble(oItem, 'deviations', vInd.Deviations);
      if sgcTraderChartIndicatorValidate(vInd, vReason) and
        sgcTraderChartCanAdd(aSetup.Indicators, vKind, vReason) then
        aSetup.Indicators := aSetup.Indicators + [vInd];
    end;
  finally
    oRoot.Free;
  end;
end;

function sgcTraderChartSetupFileName(const aPanelKey: string): string;
var
  i: Integer;
  c: Char;
  vGap: Boolean;
begin
  Result := '';
  vGap := False;
  for i := 1 to Length(aPanelKey) do
  begin
    c := aPanelKey[i];
    if CharInSet(c, ['a' .. 'z', 'A' .. 'Z', '0' .. '9']) then
    begin
      if vGap and (Result <> '') then
        Result := Result + '_';
      vGap := False;
      Result := Result + LowerCase(c);
    end
    else
      vGap := True;
  end;
  if Result = '' then
    Result := 'chart';
  Result := Result + '.json';
end;

function sgcTraderChartTagWidth(const aText: string; aScale: Double): Double;
var
  i: Integer;
begin
  if aScale <= 0 then
    aScale := 1;
  Result := CS_SGCTRADER_CHART_TAG_PAD_PX;
  for i := 1 to Length(aText) do
    if CharInSet(aText[i], ['.', ',']) then
      Result := Result + CS_SGCTRADER_CHART_TAG_DOT_PX
    else
      Result := Result + CS_SGCTRADER_CHART_TAG_DIGIT_PX;
  Result := Result * aScale;
end;

function sgcTraderChartRightMargin(const aTagWidth, aAxisWidth: Double;
  aBase: Integer): Integer;
begin
  Result := aBase;
  if aTagWidth > aAxisWidth then
    Result := aBase + Ceil(aTagWidth - aAxisWidth);
end;

initialization

gInvariant := TFormatSettings.Invariant;

end.
