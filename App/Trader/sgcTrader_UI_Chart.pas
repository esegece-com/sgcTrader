{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Chart;

{$I sgcVer.inc}
{ The Chart panel (phase 4.1a, chart core): a TsgcVCLChart with the price
  series and the volume bars in a lower pane, fed from the hub on the frame
  tick.

  Data: the candles of (broker, symbol, interval) and the ticker. When the
  HistoryVersion of the candles moved, the slice of the series is reloaded
  (only the changed tail when the slice just moved forward), otherwise the
  live last bar goes to UpdateLastOHLC. Scrolling or zooming left past the
  oldest loaded bar reloads an older slice of the series, or past the oldest
  bar of the series asks the hub for older bars (RequestCandles); X values
  are absolute times, so the view does not jump when they arrive.

  The render rules are the constants of sgcTrader_UI_Chart_Logic.

  Phase 4.1b: PriceSeries always holds the real bars and is the Source of
  the volume and of the indicators (sgcTrader_UI_Chart_Indicators); the
  Heikin-Ashi bars go to a display series of their own, so on Heikin-Ashi
  the indicators still compute from the market candles, and a one point
  series with the real last close carries the last value tag. The interval,
  the chart type and the indicators are kept per panel in
  sgcTraderDataFolder\charts\<panel>.json (sgcTrader_UI_Chart_Setup). The
  right margin grows when the last value tag is wider than the price axis
  band. Drawings (part 2) go to Chart.Drawings. }

interface

uses
  Winapi.Windows, System.SysUtils, System.Classes, System.Math,
  System.IOUtils, System.Types, Vcl.Graphics, Vcl.Controls, Vcl.Forms,
  Vcl.StdCtrls, Vcl.ExtCtrls, Vcl.Menus,
  // sgc
  sgcUICore_Canvas, sgcUICore_Theme, sgcUICore_Theme_VCL, sgcCharts_Types,
  sgcCharts_Buffer, sgcCharts_Axis, sgcCharts_Interaction, sgcCharts_Drawing,
  sgcCharts_Chart, sgcCharts_Series, sgcCharts_Series_Financial, sgcCharts_VCL,
  sgcToolbar_Model, sgcToolbar_VCL, sgcTrader_Decimal, sgcTrader_Types,
  sgcTrader_Candles,
  sgcTrader_Broker, sgcTrader_Hub, sgcTrader_UI_Panel, sgcTrader_UI_Notify,
  sgcTrader_UI_Chart_Logic, sgcTrader_UI_Chart_Setup,
  sgcTrader_UI_Chart_Indicators, sgcTrader_UI_Chart_Drawings,
  sgcTrader_UI_Chart_Orders,
  sgcTrader_UI_Main_Logic;

type
  { the price chart of a symbol }
  { an order asked on the chart (plot menu or Ctrl+click): the main window
    sends it to the order entry of the link of the chart }
  TsgcTraderChartOrderRequestEvent = procedure(Sender: TObject;
    aSide: TsgcTraderSide; aOrderType: TsgcTraderOrderType;
    const aPrice: TsgcTraderDecimal) of object;

  TsgcTraderChartPanel = class(TsgcTraderPanel)
  private
    FToolbar: TsgcVCLToolbar;
    FStateItem: TsgcToolbarItem;
    FHost: TPanel;
    FPlaceholder: TLabel;
    FView: TsgcVCLChart;
    FChart: TsgcChart;
    FCandle: TsgcChartSeries_Candlestick;
    FOHLC: TsgcChartSeries_OHLC;
    FLine: TsgcChartSeries_Line;
    FVolume: TsgcChartSeries_Volume;
    FHACandle: TsgcChartSeries_Candlestick;
    FRealTag: TsgcChartSeries_Line;
    FTagX: TArray<Double>;
    FTagY: TArray<Double>;
    FHA: TsgcTraderChartHeikinAshi;
    FIndicators: TsgcTraderChartIndicatorList;
    FPicker: TsgcTraderChartIndicatorPicker;
    FTheme: TsgcUITheme;
    // setup file and the fit of the last value tag
    FSetupLoaded: Boolean;
    FTagText: string;
    FAxisBand: Double;
    FFitPending: Boolean;
    // what is shown
    FBrokerKey: string;
    FSymbol: string;
    FInterval: TsgcTraderInterval;
    FChartType: TsgcTraderChartType;
    FLinkVersion: Int64;
    FOwnSymbol: Boolean;
    FActiveVersion: Int64;
    // hub
    FCandleHandle: Integer;
    FTickerHandle: Integer;
    FCandleVersion: Int64;
    FTickerVersion: Int64;
    FStatusVersion: Int64;
    FHistoryVersion: Int64;
    FReloadPending: Boolean;
    FHistoryAsked: Boolean;
    FHistoryAskedMs: Int64;
    FLive: Boolean;
    FBlockReason: string;
    FDecimals: Integer;
    FHasInstrument: Boolean;
    FInstrumentMs: Int64;
    FBackfillMs: Int64;
    FBackfillOldest: Int64;
    FFpsStartMs: Int64;
    FFpsFrames: Integer;
    // the loaded slice
    FBars: TArray<TsgcTraderCandle>;
    FWindow: TsgcTraderChartWindow;
    FSeriesOldest: Int64;
    FOffsetMs: Int64;
    FLineX: TArray<Double>;
    FLineY: TArray<Double>;
    // drawings (sgcTrader_UI_Chart_Drawings): FDrawings is the model in
    // (time, price), the chart items follow it with the X of FOffsetMs
    FDrawMenu: TPopupMenu;
    FDrawings: TsgcTraderChartDrawings;
    FDrawingSaver: TsgcTraderChartDrawingSaver;
    FDrawingsBroker: string;
    FDrawingsSymbol: string;
    FDrawingsFile: string;
    FDrawingsText: string;
    FDrawingsApplied: Boolean;
    FDrawingsOffsetMs: Int64;
    FDrawingsChanged: Boolean;
    FDrawingsApplying: Boolean;
    // order lines (sgcTrader_UI_Chart_Orders): the open orders of the
    // account of FBrokerKey and the commands of the chart in flight
    FOrderMenu: TPopupMenu;
    FOrdersBroker: string;
    FAccountVersion: Int64;
    FOrders: TArray<TsgcTraderOrder>;
    FOrdersDirty: Boolean;
    FPending: TsgcTraderChartOrderPendings;
    FPriceTick: TsgcTraderDecimal;
    FQtyDecimals: Integer;
    FLastPrice: Double;
    FFrameMs: Int64;
    FMenuOrderId: string;
    FConfirm: TFunc<string, string, Boolean>;
    // order requests (phase 5.3b): the plot menu and its items, Ctrl+click
    FPlotMenu: TPopupMenu;
    FMenuRequests: TsgcTraderChartOrderRequests;
    FOrderKinds: TsgcTraderOrderKinds;
    FCtrlClick: Boolean;
    FCtrlClickPoint: TPoint;
    FOnOrderRequest: TsgcTraderChartOrderRequestEvent;
    // position and liquidation lines (phase 5.3c): the positions of the
    // account, the mark price of the ticker and the close or bracket command
    // in flight (FPositionPendingMs 0 = none)
    FPositions: TArray<TsgcTraderPosition>;
    FMarkPrice: Double;
    FPositionDirty: Boolean;
    FPositionMs: Int64;
    FPositionPendingMs: Int64;
    FPositionPendingClose: Boolean;
    FPositionPendingOrders: Integer;
    procedure DoSetDrawingTool(aTool: TsgcChartDrawingTool);
    procedure DoSyncDrawingTool;
    procedure OnViewKeyDown(Sender: TObject; var Key: Word; Shift: TShiftState);
    procedure OnChartDrawingDragStart(Sender: TObject; aIndex: Integer;
      var aAllow: Boolean);
    procedure OnChartDrawingDragEnd(Sender: TObject; aIndex: Integer;
      aOldX, aOldY, aNewX, aNewY: Double; var aAccept: Boolean);
    procedure OnChartDrawingClick(Sender: TObject; aIndex: Integer;
      aPart: TsgcChartDrawingPart);
    procedure OnChartDrawingCreated(Sender: TObject; aIndex: Integer);
    procedure OnChartDrawingRemoved(Sender: TObject; aIndex: Integer;
      const aKey: string);
    procedure OnChartDrawingContextMenu(Sender: TObject; aIndex: Integer;
      aPart: TsgcChartDrawingPart; X, Y: Double; var aHandled: Boolean);
    procedure OnOrderMenuCancel(Sender: TObject);
    procedure OnOrderMenuLastPrice(Sender: TObject);
    procedure OnViewContextPopup(Sender: TObject; MousePos: TPoint;
      var Handled: Boolean);
    procedure OnViewMouseDown(Sender: TObject; Button: TMouseButton;
      Shift: TShiftState; X, Y: Integer);
    procedure OnViewMouseUp(Sender: TObject; Button: TMouseButton;
      Shift: TShiftState; X, Y: Integer);
    procedure OnPlotMenuClick(Sender: TObject);
    function DoRequestsAt(X, Y: Integer;
      out aRequests: TsgcTraderChartOrderRequests): Boolean;
    procedure DoOrderRequest(const aRequest: TsgcTraderChartOrderRequest);
    procedure DoCheckOrders(aNowMs: Int64);
    procedure DoSyncOrderLines;
    procedure DoSyncPositionLines;
    procedure DoApplyTradeLine(const aKey, aText: string;
      const aPrice: TsgcTraderDecimal; aColor: Cardinal;
      aDash: TsgcChartDrawingDash; aLocked, aPositionStyle: Boolean);
    procedure DoRemoveTradeLines(const aPrefix, aKeep: string);
    procedure DoStartPositionPending(aClose: Boolean);
    function DoFindPosition(out aPosition: TsgcTraderPosition): Boolean;
    function DoPositionPrice: Double;
    function DoTriggerPrice: Double;
    function DoSettleAsset: string;
    procedure OnChartDrawingDragging(Sender: TObject; aIndex: Integer;
      aX, aY: Double);
    function DoDrawingIndex(const aKey: string): Integer;
    function DoOrderIdOf(aIndex: Integer): string;
    function DoFindOrder(const aClientOrderId: string;
      out aOrder: TsgcTraderOrder): Boolean;
    function DoConfirmDialog(const aTitle, aText: string): Boolean;
    function DoAmendOrder(const aClientOrderId: string;
      const aNewPrice: TsgcTraderDecimal): Boolean;
    procedure OnDrawMenuDelete(Sender: TObject);
    procedure OnDrawMenuDeleteAll(Sender: TObject);
    procedure DoCheckDrawings(aNowMs: Int64);
    procedure DoSwitchDrawings(aNowMs: Int64);
    procedure DoApplyDrawings;
    procedure DoReadDrawings;
    procedure DoSaveDrawings(aNowMs: Int64);
    procedure DoBuild;
    procedure DoBuildToolbar;
    procedure OnToolbarItemClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure DoSetInterval(aInterval: TsgcTraderInterval);
    procedure DoSetChartType(aType: TsgcTraderChartType);
    procedure DoApplySeriesVisibility;
    procedure DoSubscribe;
    procedure DoUnsubscribe;
    procedure DoClearData;
    procedure DoCheckLink;
    procedure DoCheckStatus;
    procedure DoCheckInstrument(aNowMs: Int64);
    procedure DoCheckFrameRate(aNowMs: Int64);
    procedure DoCheckHistory(aNowMs: Int64);
    procedure DoReadCandles;
    procedure DoReadTicker;
    procedure DoReload;
    procedure DoFullLoad;
    procedure DoApplyTail(aFrom: Integer);
    procedure DoUpdateLast(const aCandle: TsgcTraderCandle);
    procedure DoPushBar(aIndex: Integer);
    procedure DoLoadLine;
    procedure DoCheckView(aNowMs: Int64);
    procedure DoUpdateState;
    procedure DoUpdateRealTag;
    procedure DoCheckAxisFit;
    procedure DoShowPicker;
    function OnPickerAdd(Sender: TObject;
      const aIndicator: TsgcTraderChartIndicator; out aReason: string): Boolean;
    procedure OnIndicatorsChange(Sender: TObject);
    function DoSetupFile: string;
    procedure DoLoadSetup;
    procedure DoSaveSetup;
    procedure DoSyncToolbar;
    function DoShownSeries: TsgcChartSeries;
    function DoViewMinTime: Int64;
    function DoXAxis: TsgcChartAxis;
  protected
    { the drop of order line aIndex at aNewY (OnDrawingDragEnd): snapped to
      the tick, amended after the confirmation; False puts the line back }
    function DoOrderLineDrop(aIndex: Integer; aNewY: Double): Boolean;
    { the cancel box of order line aIndex (OnDrawingClick) }
    procedure DoOrderLineCancel(aIndex: Integer);
    { the drop of the position line aIndex at aNewY (OnDrawingDragEnd, which
      always puts the line back): a reduce only take profit or stop market
      for the whole position after the confirmation; True when placed }
    function DoPositionLineDrop(aIndex: Integer; aNewY: Double): Boolean;
    { the cancel box of the position line aIndex (OnDrawingClick): closes the
      position after the confirmation }
    procedure DoPositionLineClose(aIndex: Integer);
    { the plot menu at (X, Y) of the view: the order request items; False
      outside the price plot, before the instrument or without a handler }
    function PreparePlotMenu(X, Y: Integer): Boolean;
    property PlotMenu: TPopupMenu read FPlotMenu;
    { when assigned it answers the confirmations instead of the task dialog
      (a verification seam); the notices are toasts (DoNotify) }
    property Confirm: TFunc<string, string, Boolean> read FConfirm
      write FConfirm;
  public
    constructor Create(aOwner: TComponent); override;
    destructor Destroy; override;
    procedure FrameTick(aNowMs: Int64); override;
    function IsLatencySensitive: Boolean; override;
    procedure DoReleaseMarketData; override;
    procedure ApplyTheme(aTheme: TsgcUITheme); override;
    property Chart: TsgcChart read FChart;
    { the OHLC data of the chart (raw bars, Heikin-Ashi bars in that mode),
      always fed: the Source of the volume and of the 4.1b indicators }
    property PriceSeries: TsgcChartSeries_Candlestick read FCandle;
    property BrokerKey: string read FBrokerKey;
    property Symbol: string read FSymbol;
    property Interval: TsgcTraderInterval read FInterval;
    property ChartType: TsgcTraderChartType read FChartType;
    { an order asked on the plot: the menu items "Buy limit @ <price>" and
      the others, or Ctrl+click for the limit on the passive side }
    property OnOrderRequest: TsgcTraderChartOrderRequestEvent
      read FOnOrderRequest write FOnOrderRequest;
  end;

implementation

{$R *.dfm}

uses
  System.UITypes,
  // sgc
  sgcNavigation_Dialog, sgcNavigation_Dialog_VCL, sgcTrader_UI_Workspace;

const
  CS_CHART_PANE_PRICE = 'price';
  CS_CHART_PANE_VOLUME = 'volume';
  CS_CHART_AXIS_X = 'X';
  CS_CHART_AXIS_PRICE = 'Y';
  CS_CHART_AXIS_VOLUME = 'V';
  CS_CHART_TAG_TYPE = 100;
  CS_CHART_TAG_INDICATORS = 200;
  // + Ord(TsgcChartDrawingTool)
  CS_CHART_TAG_DRAW = 300;
  CS_CHART_DRAW_TOOLS: array [0 .. 3] of TsgcChartDrawingTool = (cdtNone,
    cdtHorizontalLine, cdtTrendLine, cdtFibonacci);
  CS_CHART_DRAW_CAPTIONS: array [0 .. 3] of string = ('Cursor', 'HLine',
    'Trend', 'Fib');
  CS_CHART_DRAW_HINTS: array [0 .. 3] of string =
    ('Select and move drawings (Del removes, Esc cancels)',
    'Horizontal line: click a price', 'Trend line: drag between two points',
    'Fibonacci retracement: drag from the first to the second anchor');
  CS_CHART_DRAW_KINDS: array [TsgcTraderChartDrawingKind]
    of TsgcChartDrawingKind = (cdkHorizontalLine, cdkTrendLine, cdkFibonacci);
  CS_CHART_MARGIN_RIGHT = 4;
  CS_CHART_SETUP_FOLDER = 'charts';
  CS_CHART_INSTRUMENT_RETRY_MS = 500;
  CS_CHART_FPS_FRAMES = 32;

type
  TsgcTraderChartColors = record
    Up: TsgcUIColor;
    Down: TsgcUIColor;
    VolumeUp: TsgcUIColor;
    VolumeDown: TsgcUIColor;
    Line: TsgcUIColor;
  end;

  { the one place of the chart colours (a colour blind preset later) }
function DoChartColors: TsgcTraderChartColors;
begin
  Result.Up := sgcUIARGB(255, $26, $A6, $9A);
  Result.Down := sgcUIARGB(255, $EF, $53, $50);
  Result.VolumeUp := sgcUIARGB(110, $26, $A6, $9A);
  Result.VolumeDown := sgcUIARGB(110, $EF, $53, $50);
  Result.Line := sgcUIARGB(255, $29, $8E, $F5);
end;

constructor TsgcTraderChartPanel.Create(aOwner: TComponent);
begin
  inherited Create(aOwner);
  FActiveVersion := -1;
  Title := 'Chart';
  FInterval := ti1m;
  FChartType := tctCandles;
  FDecimals := CS_SGCTRADER_CHART_DEFAULT_DECIMALS;
  FTheme := utDark;
  FHA := TsgcTraderChartHeikinAshi.Create;
  FDrawingSaver := TsgcTraderChartDrawingSaver.Create;
  SetLength(FTagX, 1);
  SetLength(FTagY, 1);
  DoBuild;
end;

destructor TsgcTraderChartPanel.Destroy;
begin
  // a change that waits for its coalesced write
  if FChart <> nil then
  begin
    if FDrawingsChanged and FDrawingsApplied then
      DoReadDrawings;
    if FDrawingsChanged or FDrawingSaver.Dirty then
      DoSaveDrawings(0);
    FChart.OnDrawingDragStart := nil;
    FChart.OnDrawingDragEnd := nil;
    FChart.OnDrawingDragging := nil;
    FChart.OnDrawingClick := nil;
    FChart.OnDrawingCreated := nil;
    FChart.OnDrawingRemoved := nil;
    FChart.OnDrawingContextMenu := nil;
  end;
  FreeAndNil(FDrawingSaver);
  DoUnsubscribe;
  FreeAndNil(FIndicators);
  FreeAndNil(FHA);
  inherited;
end;

procedure TsgcTraderChartPanel.DoBuild;
var
  oMenuItem: TMenuItem;
  oAxis: TsgcChartAxis;
  oPane: TsgcChartPane;
  vColors: TsgcTraderChartColors;
  vDecimation: TsgcChartDecimation;
begin
  vColors := DoChartColors;
  if CS_SGCTRADER_CHART_DECIMATION then
    vDecimation := dmMinMax
  else
    vDecimation := dmNone;
  DoBuildToolbar;
  FHost := TPanel.Create(Self);
  FHost.Parent := Self;
  FHost.Align := alClient;
  FHost.BevelOuter := bvNone;
  FHost.ParentBackground := False;
  FHost.ShowCaption := False;
  FPlaceholder := DoNewPlaceholder(FHost, 'No data');
  // the model
  FChart := TsgcChart.Create(Self);
  FChart.Title.Visible := False;
  FChart.Subtitle.Visible := False;
  FChart.Legend.Visible := False;
  FChart.Margins.Left := 4;
  FChart.Margins.Top := 4;
  FChart.Margins.Right := 4;
  FChart.Margins.Bottom := 4;
  FChart.MaxFPS := CS_SGCTRADER_CHART_MAX_FPS;
  FChart.TimeWindow := sgcTraderChartWindowSeconds(FInterval,
    CS_SGCTRADER_CHART_START_BARS);
  FChart.Interaction.ZoomMode := czmX;
  FChart.Interaction.Crosshair := True;
  FChart.Interaction.Tooltip := False;
  FChart.Interaction.SnapToPoint := False;
  FChart.Interaction.BoxZoom := False;
  // a scrolled view stays where the user left it (double click resets it)
  FChart.Interaction.AutoScrollResumeDelay := 0;
  oPane := FChart.Panes.Add;
  oPane.Name := CS_CHART_PANE_PRICE;
  oPane.HeightPercent := 100 - CS_SGCTRADER_CHART_VOLUME_PERCENT;
  oPane := FChart.Panes.Add;
  oPane.Name := CS_CHART_PANE_VOLUME;
  oPane.HeightPercent := CS_SGCTRADER_CHART_VOLUME_PERCENT;
  oAxis := FChart.Axes.Find(CS_CHART_AXIS_X);
  oAxis.AxisType := catDateTime;
  oAxis := FChart.Axes.Find(CS_CHART_AXIS_PRICE);
  oAxis.Position := capRight;
  oAxis.Pane := CS_CHART_PANE_PRICE;
  oAxis.LabelFormat := sgcTraderChartPriceMask(FDecimals);
  oAxis := FChart.Axes.Add;
  oAxis.Name := CS_CHART_AXIS_VOLUME;
  oAxis.Position := capRight;
  oAxis.Pane := CS_CHART_PANE_VOLUME;
  oAxis.GridVisible := False;
  // the series: the candles always hold the data
  FCandle := TsgcChartSeries_Candlestick.Create(Self);
  FCandle.Title := 'Price';
  FCandle.Capacity := CS_SGCTRADER_CHART_CAPACITY;
  FCandle.BufferMode := cbmOverwrite;
  FCandle.Decimation := vDecimation;
  FCandle.UpColor := vColors.Up;
  FCandle.DownColor := vColors.Down;
  FCandle.AxisX := CS_CHART_AXIS_X;
  FCandle.AxisY := CS_CHART_AXIS_PRICE;
  FCandle.Chart := FChart;
  FOHLC := TsgcChartSeries_OHLC.Create(Self);
  FOHLC.Title := 'Price';
  FOHLC.Capacity := CS_SGCTRADER_CHART_CAPACITY;
  FOHLC.BufferMode := cbmOverwrite;
  FOHLC.Decimation := vDecimation;
  FOHLC.UpColor := vColors.Up;
  FOHLC.DownColor := vColors.Down;
  FOHLC.AxisX := CS_CHART_AXIS_X;
  FOHLC.AxisY := CS_CHART_AXIS_PRICE;
  FOHLC.Chart := FChart;
  FLine := TsgcChartSeries_Line.Create(Self);
  FLine.Title := 'Price';
  FLine.Capacity := CS_SGCTRADER_CHART_CAPACITY;
  FLine.BufferMode := cbmOverwrite;
  FLine.Decimation := vDecimation;
  FLine.Color := vColors.Line;
  FLine.AxisX := CS_CHART_AXIS_X;
  FLine.AxisY := CS_CHART_AXIS_PRICE;
  FLine.Chart := FChart;
  // Heikin-Ashi display bars; PriceSeries keeps the market bars
  FHACandle := TsgcChartSeries_Candlestick.Create(Self);
  FHACandle.Title := 'Heikin-Ashi';
  FHACandle.Capacity := CS_SGCTRADER_CHART_CAPACITY;
  FHACandle.BufferMode := cbmOverwrite;
  FHACandle.Decimation := vDecimation;
  FHACandle.UpColor := vColors.Up;
  FHACandle.DownColor := vColors.Down;
  FHACandle.AxisX := CS_CHART_AXIS_X;
  FHACandle.AxisY := CS_CHART_AXIS_PRICE;
  FHACandle.Chart := FChart;
  // one point, the real last close: the last value tag on Heikin-Ashi
  FRealTag := TsgcChartSeries_Line.Create(Self);
  FRealTag.Title := 'Last';
  FRealTag.Capacity := 1;
  FRealTag.BufferMode := cbmOverwrite;
  FRealTag.Color := sgcUIARGB(1, 0, 0, 0);
  FRealTag.AxisX := CS_CHART_AXIS_X;
  FRealTag.AxisY := CS_CHART_AXIS_PRICE;
  FRealTag.Chart := FChart;
  FVolume := TsgcChartSeries_Volume.Create(Self);
  FVolume.Title := 'Volume';
  FVolume.Source := FCandle;
  FVolume.UpColor := vColors.VolumeUp;
  FVolume.DownColor := vColors.VolumeDown;
  FVolume.AxisX := CS_CHART_AXIS_X;
  FVolume.AxisY := CS_CHART_AXIS_VOLUME;
  FVolume.Chart := FChart;
  DoApplySeriesVisibility;
  // the view
  FView := TsgcVCLChart.Create(Self);
  FView.Parent := FHost;
  FView.Align := alClient;
  FView.Chart := FChart;
  FView.Visible := False;
  FView.OnKeyDown := OnViewKeyDown;
  FIndicators := TsgcTraderChartIndicatorList.Create(Self, FChart, FCandle,
    FHost, CS_CHART_AXIS_X, CS_CHART_AXIS_PRICE, CS_CHART_PANE_VOLUME);
  FIndicators.OnChange := OnIndicatorsChange;
  // the drawings and the order lines: the public events of the chart
  FChart.OnDrawingDragStart := OnChartDrawingDragStart;
  FChart.OnDrawingDragEnd := OnChartDrawingDragEnd;
  FChart.OnDrawingDragging := OnChartDrawingDragging;
  FChart.OnDrawingClick := OnChartDrawingClick;
  FChart.OnDrawingCreated := OnChartDrawingCreated;
  FChart.OnDrawingRemoved := OnChartDrawingRemoved;
  FChart.OnDrawingContextMenu := OnChartDrawingContextMenu;
  FDrawMenu := TPopupMenu.Create(Self);
  oMenuItem := TMenuItem.Create(FDrawMenu);
  oMenuItem.Caption := 'Delete';
  oMenuItem.OnClick := OnDrawMenuDelete;
  FDrawMenu.Items.Add(oMenuItem);
  oMenuItem := TMenuItem.Create(FDrawMenu);
  oMenuItem.Caption := 'Delete all';
  oMenuItem.OnClick := OnDrawMenuDeleteAll;
  FDrawMenu.Items.Add(oMenuItem);
  FOrderMenu := TPopupMenu.Create(Self);
  oMenuItem := TMenuItem.Create(FOrderMenu);
  oMenuItem.Caption := 'Cancel order';
  oMenuItem.OnClick := OnOrderMenuCancel;
  FOrderMenu.Items.Add(oMenuItem);
  oMenuItem := TMenuItem.Create(FOrderMenu);
  oMenuItem.Caption := 'Move to last price';
  oMenuItem.OnClick := OnOrderMenuLastPrice;
  FOrderMenu.Items.Add(oMenuItem);
  FPlotMenu := TPopupMenu.Create(Self);
  // the captions carry prices: no automatic accelerators
  FPlotMenu.AutoHotkeys := maManual;
  FView.OnContextPopup := OnViewContextPopup;
  FView.OnMouseDown := OnViewMouseDown;
  FView.OnMouseUp := OnViewMouseUp;
end;

procedure TsgcTraderChartPanel.DoBuildToolbar;
var
  i: Integer;
  t: TsgcTraderChartType;
  oItem: TsgcToolbarItem;
begin
  FToolbar := TsgcVCLToolbar.Create(Self);
  FToolbar.Parent := Self;
  FToolbar.Align := alTop;
  FToolbar.ShowCaptions := True;
  FToolbar.ShowHint := True;
  FToolbar.OnItemClick := OnToolbarItemClick;
  for i := Low(CS_SGCTRADER_CHART_INTERVALS)
    to High(CS_SGCTRADER_CHART_INTERVALS) do
  begin
    oItem := FToolbar.Items.Add;
    oItem.Kind := tikToggle;
    oItem.GroupIndex := 1;
    oItem.Caption := sgcTraderChartIntervalCaption
      (CS_SGCTRADER_CHART_INTERVALS[i]);
    oItem.Hint := 'Interval ' + oItem.Caption;
    oItem.Tag := i;
    oItem.Down := CS_SGCTRADER_CHART_INTERVALS[i] = FInterval;
  end;
  FToolbar.Items.Add.Kind := tikSeparator;
  for t := Low(TsgcTraderChartType) to High(TsgcTraderChartType) do
  begin
    oItem := FToolbar.Items.Add;
    oItem.Kind := tikToggle;
    oItem.GroupIndex := 2;
    oItem.Caption := sgcTraderChartTypeCaption(t);
    oItem.Hint := 'Chart type ' + oItem.Caption;
    // the bar keeps the short caption so the drawing tools fit at the
    // default size; the hint (also the accessible description of the item)
    // has the full name
    if t = tctHeikinAshi then
      oItem.Caption := 'HA';
    oItem.Tag := CS_CHART_TAG_TYPE + Ord(t);
    oItem.Down := t = FChartType;
  end;
  FToolbar.Items.Add.Kind := tikSeparator;
  oItem := FToolbar.Items.Add;
  oItem.Kind := tikButton;
  oItem.Caption := 'fx';
  oItem.Hint := 'Indicators: add an indicator';
  oItem.Tag := CS_CHART_TAG_INDICATORS;
  // the drawing tools: after one drawing the chart goes back to cdtNone
  FToolbar.Items.Add.Kind := tikSeparator;
  for i := Low(CS_CHART_DRAW_TOOLS) to High(CS_CHART_DRAW_TOOLS) do
  begin
    oItem := FToolbar.Items.Add;
    oItem.Kind := tikToggle;
    oItem.GroupIndex := 3;
    oItem.Caption := CS_CHART_DRAW_CAPTIONS[i];
    oItem.Hint := CS_CHART_DRAW_HINTS[i];
    oItem.Tag := CS_CHART_TAG_DRAW + Ord(CS_CHART_DRAW_TOOLS[i]);
    oItem.Down := CS_CHART_DRAW_TOOLS[i] = cdtNone;
  end;
  FToolbar.Items.Add.Kind := tikSpacer;
  FStateItem := FToolbar.Items.Add;
  FStateItem.Kind := tikLabel;
  FStateItem.Tag := -1;
end;

procedure TsgcTraderChartPanel.OnToolbarItemClick(Sender: TObject;
  aItem: TsgcToolbarItem);
begin
  if aItem.Tag = CS_CHART_TAG_INDICATORS then
  begin
    DoShowPicker;
    Exit;
  end;
  if aItem.Kind <> tikToggle then
    Exit;
  aItem.Down := True;
  if aItem.Tag >= CS_CHART_TAG_DRAW then
    DoSetDrawingTool(TsgcChartDrawingTool(aItem.Tag - CS_CHART_TAG_DRAW))
  else if aItem.Tag >= CS_CHART_TAG_TYPE then
    DoSetChartType(TsgcTraderChartType(aItem.Tag - CS_CHART_TAG_TYPE))
  else if (aItem.Tag >= Low(CS_SGCTRADER_CHART_INTERVALS)) and
    (aItem.Tag <= High(CS_SGCTRADER_CHART_INTERVALS)) then
    DoSetInterval(CS_SGCTRADER_CHART_INTERVALS[aItem.Tag]);
end;

procedure TsgcTraderChartPanel.DoSetInterval(aInterval: TsgcTraderInterval);
begin
  if aInterval = FInterval then
    Exit;
  FInterval := aInterval;
  FChart.TimeWindow := sgcTraderChartWindowSeconds(FInterval,
    CS_SGCTRADER_CHART_START_BARS);
  DoUnsubscribe;
  DoClearData;
  // the next load reads the drawings file again (another panel may have
  // changed it); the anchors are times, so nothing moves
  FDrawingsSymbol := '';
  DoUpdateState;
  DoSaveSetup;
end;

procedure TsgcTraderChartPanel.DoSetChartType(aType: TsgcTraderChartType);
begin
  if aType = FChartType then
    Exit;
  FChartType := aType;
  DoApplySeriesVisibility;
  if Length(FBars) > 0 then
    DoFullLoad;
  DoSaveSetup;
end;

function TsgcTraderChartPanel.DoShownSeries: TsgcChartSeries;
begin
  case FChartType of
    tctOHLC:
      Result := FOHLC;
    tctLine:
      Result := FLine;
    tctHeikinAshi:
      Result := FHACandle;
  else
    Result := FCandle;
  end;
end;

procedure TsgcTraderChartPanel.DoSyncToolbar;
var
  i: Integer;
  oItem: TsgcToolbarItem;
begin
  for i := 0 to FToolbar.Items.Count - 1 do
  begin
    oItem := FToolbar.Items[i];
    if oItem.Kind <> tikToggle then
      Continue;
    if oItem.Tag >= CS_CHART_TAG_DRAW then
      oItem.Down := oItem.Tag - CS_CHART_TAG_DRAW = Ord
        (FChart.Interaction.DrawingTool)
    else if oItem.Tag >= CS_CHART_TAG_TYPE then
      oItem.Down := oItem.Tag - CS_CHART_TAG_TYPE = Ord(FChartType)
    else if (oItem.Tag >= Low(CS_SGCTRADER_CHART_INTERVALS)) and
      (oItem.Tag <= High(CS_SGCTRADER_CHART_INTERVALS)) then
      oItem.Down := CS_SGCTRADER_CHART_INTERVALS[oItem.Tag] = FInterval;
  end;
end;

function TsgcTraderChartPanel.DoSetupFile: string;
begin
  // Title until the workspace passes a stable panel key
  Result := TPath.Combine(TPath.Combine(sgcTraderDataFolder,
    CS_CHART_SETUP_FOLDER), sgcTraderChartSetupFileName(Title));
end;

procedure TsgcTraderChartPanel.DoLoadSetup;
var
  vSetup: TsgcTraderChartSetup;
  vFile, vReason: string;
  i: Integer;
begin
  FSetupLoaded := True;
  vFile := DoSetupFile;
  try
    if not TFile.Exists(vFile) or not sgcTraderChartSetupFromJSON
      (TFile.ReadAllText(vFile, TEncoding.UTF8), vSetup) then
      Exit;
  except
    Exit;
  end;
  FInterval := vSetup.Interval;
  FChart.TimeWindow := sgcTraderChartWindowSeconds(FInterval,
    CS_SGCTRADER_CHART_START_BARS);
  FChartType := vSetup.ChartType;
  DoApplySeriesVisibility;
  FIndicators.Clear;
  for i := 0 to High(vSetup.Indicators) do
    FIndicators.Add(vSetup.Indicators[i], vReason);
  FIndicators.ApplyTheme(FTheme);
  DoSyncToolbar;
end;

procedure TsgcTraderChartPanel.DoSaveSetup;
var
  vSetup: TsgcTraderChartSetup;
  vFile: string;
begin
  if not FSetupLoaded then
    Exit;
  vSetup.Interval := FInterval;
  vSetup.ChartType := FChartType;
  vSetup.Indicators := FIndicators.Indicators;
  vFile := DoSetupFile;
  try
    ForceDirectories(ExtractFilePath(vFile));
    TFile.WriteAllText(vFile, sgcTraderChartSetupToJSON(vSetup),
      TEncoding.UTF8);
  except
    // a setup that cannot be written is not worth an error dialog
  end;
end;

procedure TsgcTraderChartPanel.DoShowPicker;
var
  vPoint: TPoint;
begin
  if FPicker = nil then
  begin
    FPicker := TsgcTraderChartIndicatorPicker.CreatePicker(Self);
    FPicker.OnAdd := OnPickerAdd;
  end;
  FPicker.ApplyTheme(FTheme);
  vPoint := FToolbar.ClientToScreen(Point(0, FToolbar.Height));
  vPoint.X := Max(vPoint.X, Mouse.CursorPos.X - 40);
  FPicker.ShowAt(vPoint);
end;

function TsgcTraderChartPanel.OnPickerAdd(Sender: TObject;
  const aIndicator: TsgcTraderChartIndicator; out aReason: string): Boolean;
begin
  Result := FIndicators.Add(aIndicator, aReason);
  if Result then
  begin
    FIndicators.ApplyTheme(FTheme);
    DoSaveSetup;
  end;
end;

procedure TsgcTraderChartPanel.OnIndicatorsChange(Sender: TObject);
begin
  DoSaveSetup;
end;

procedure TsgcTraderChartPanel.DoUpdateRealTag;
var
  n: Integer;
  vColors: TsgcTraderChartColors;
  vColor: TsgcUIColor;
begin
  n := Length(FBars);
  if (FChartType <> tctHeikinAshi) or (n = 0) then
    Exit;
  vColors := DoChartColors;
  if FBars[n - 1].Close >= FBars[n - 1].Open then
    vColor := vColors.Up
  else
    vColor := vColors.Down;
  if FRealTag.LastValueMarker.Color <> vColor then
    FRealTag.LastValueMarker.Color := vColor;
  FTagX[0] := sgcTraderChartTimeToX(FBars[n - 1].OpenTime, FOffsetMs);
  FTagY[0] := FBars[n - 1].Close;
  FRealTag.Clear;
  FRealTag.Buffer.AppendBatch(FTagX, FTagY);
  FRealTag.Changed;
end;

procedure TsgcTraderChartPanel.DoCheckAxisFit;
var
  oAxis: TsgcChartAxis;
  vRect: TsgcUIRect;
  vBand: Double;
  vText: string;
  vMargin: Integer;
begin
  // the widest tag at the instrument precision: the last close or the top
  // of the visible range, whichever is longer
  if Length(FBars) = 0 then
    Exit;
  oAxis := FChart.Axes.Find(CS_CHART_AXIS_PRICE);
  vRect := FChart.AxisRect(oAxis);
  vBand := vRect.Right - vRect.Left;
  if (vBand <= 0) or ((vBand = FAxisBand) and not FFitPending) then
    Exit;
  FFitPending := False;
  vText := sgcTraderChartFormatPrice(FBars[High(FBars)].Close, FDecimals);
  if (vBand = FAxisBand) and (Length(vText) = Length(FTagText)) then
    Exit;
  FAxisBand := vBand;
  FTagText := vText;
  vMargin := sgcTraderChartRightMargin(sgcTraderChartTagWidth(vText,
    FView.CurrentPPI / 96), vBand, CS_CHART_MARGIN_RIGHT);
  if FChart.Margins.Right <> vMargin then
    FChart.Margins.Right := vMargin;
end;

procedure TsgcTraderChartPanel.DoApplySeriesVisibility;
var
  oShown: TsgcChartSeries;
  vBid, vAsk: Double;
begin
  // the band moves to the series shown, with its last prices
  oShown := DoShownSeries;
  vBid := Max(Max(FCandle.BidAskBand.Bid, FHACandle.BidAskBand.Bid),
    Max(FOHLC.BidAskBand.Bid, FLine.BidAskBand.Bid));
  vAsk := Max(Max(FCandle.BidAskBand.Ask, FHACandle.BidAskBand.Ask),
    Max(FOHLC.BidAskBand.Ask, FLine.BidAskBand.Ask));
  FCandle.Visible := FChartType = tctCandles;
  FHACandle.Visible := FChartType = tctHeikinAshi;
  FOHLC.Visible := FChartType = tctOHLC;
  FLine.Visible := FChartType = tctLine;
  FRealTag.Visible := FChartType = tctHeikinAshi;
  FCandle.LastValueMarker.Visible := oShown = FCandle;
  FOHLC.LastValueMarker.Visible := oShown = FOHLC;
  FLine.LastValueMarker.Visible := oShown = FLine;
  // the Heikin-Ashi close is not a market price: the tag shows the real one
  FHACandle.LastValueMarker.Visible := False;
  FRealTag.LastValueMarker.Visible := oShown = FHACandle;
  FCandle.BidAskBand.Visible := False;
  FHACandle.BidAskBand.Visible := False;
  FOHLC.BidAskBand.Visible := False;
  FLine.BidAskBand.Visible := False;
  if vAsk > 0 then
  begin
    oShown.BidAskBand.SetPrices(vBid, vAsk);
    oShown.BidAskBand.Visible := True;
  end;
end;

procedure TsgcTraderChartPanel.DoSubscribe;
begin
  if (Hub = nil) or (FCandleHandle > 0) then
    Exit;
  if (FBrokerKey = '') or (FSymbol = '') then
    Exit;
  FCandleHandle := Hub.Subscribe(FBrokerKey, FSymbol, stCandles, FInterval);
  FTickerHandle := Hub.Subscribe(FBrokerKey, FSymbol, stTicker);
  FCandleVersion := 0;
  FTickerVersion := 0;
  FLastPrice := 0;
  FMarkPrice := 0;
  FStatusVersion := 0;
  FHistoryVersion := -1;
  FReloadPending := False;
  FHistoryAsked := False;
  DoUpdateState;
end;

procedure TsgcTraderChartPanel.DoUnsubscribe;
begin
  if Hub = nil then
    Exit;
  if FCandleHandle > 0 then
    Hub.Unsubscribe(FCandleHandle);
  if FTickerHandle > 0 then
    Hub.Unsubscribe(FTickerHandle);
  FCandleHandle := 0;
  FTickerHandle := 0;
end;

procedure TsgcTraderChartPanel.DoClearData;
begin
  FBars := nil;
  FLineX := nil;
  FLineY := nil;
  FWindow := Default (TsgcTraderChartWindow);
  FSeriesOldest := 0;
  FBackfillOldest := 0;
  FHA.Clear;
  FChart.BeginUpdate;
  try
    FCandle.Clear;
    FHACandle.Clear;
    FRealTag.Clear;
    FOHLC.Clear;
    FLine.Clear;
    DoXAxis.ResetZoom;
  finally
    FChart.EndUpdate;
  end;
  FView.Visible := False;
  FPlaceholder.Visible := True;
end;

procedure TsgcTraderChartPanel.DoCheckLink;
var
  vLink: TsgcTraderHubLink;
  vKey, vSymbol: string;
begin
  vKey := FBrokerKey;
  vSymbol := FSymbol;
  if LinkColor <> tlcNone then
  begin
    vLink := Hub.GetLink(LinkColor);
    if vLink.Version <> FLinkVersion then
    begin
      FLinkVersion := vLink.Version;
      if (vLink.BrokerKey <> '') and (vLink.Symbol <> '') then
      begin
        FOwnSymbol := True;
        vKey := vLink.BrokerKey;
        vSymbol := vLink.Symbol;
      end;
    end;
  end;
  // no symbol from the link: the active broker and its default symbol, again
  // when the active broker changes
  if not FOwnSymbol and (Hub.ActiveBrokerVersion <> FActiveVersion) and
    sgcTraderPanelDefaultSource(Hub, vKey, vSymbol) then
    FActiveVersion := Hub.ActiveBrokerVersion;
  if (vKey = '') or ((vKey = FBrokerKey) and (vSymbol = FSymbol)) then
    Exit;
  DoUnsubscribe;
  FBrokerKey := vKey;
  FSymbol := vSymbol;
  FHasInstrument := False;
  DoClearData;
end;

procedure TsgcTraderChartPanel.DoCheckStatus;
var
  vStatus: TsgcTraderHubStatus;
begin
  if Hub.TryReadStatus(FBrokerKey, FStatusVersion, vStatus) then
  begin
    FLive := vStatus.MarketDataLive;
    FBlockReason := vStatus.BlockReason;
    DoUpdateState;
  end;
end;

procedure TsgcTraderChartPanel.DoCheckInstrument(aNowMs: Int64);
var
  vInstrument: TsgcTraderInstrument;
begin
  if FHasInstrument or (aNowMs - FInstrumentMs < CS_CHART_INSTRUMENT_RETRY_MS)
  then
    Exit;
  FInstrumentMs := aNowMs;
  if Hub.TryGetInstrument(FBrokerKey, FSymbol, vInstrument) then
  begin
    FHasInstrument := True;
    FDecimals := sgcTraderChartPriceDecimals(vInstrument.PriceTick);
    FPriceTick := vInstrument.PriceTick;
    FOrderKinds := vInstrument.OrderKinds;
    FQtyDecimals := sgcTraderChartPriceDecimals(vInstrument.LotStep);
    FOrdersDirty := True;
    FChart.Axes.Find(CS_CHART_AXIS_PRICE).LabelFormat :=
      sgcTraderChartPriceMask(FDecimals);
    FIndicators.SetPriceMask(sgcTraderChartPriceMask(FDecimals));
    FFitPending := True;
  end;
end;

procedure TsgcTraderChartPanel.DoCheckFrameRate(aNowMs: Int64);
var
  vFps: Integer;
begin
  // the repaint cap follows the shared frame clock (30 or 60 Hz)
  if FFpsFrames > CS_CHART_FPS_FRAMES then
    Exit;
  if FFpsFrames = 0 then
    FFpsStartMs := aNowMs;
  Inc(FFpsFrames);
  if (FFpsFrames > CS_CHART_FPS_FRAMES) and (aNowMs > FFpsStartMs) then
  begin
    vFps := Round(CS_CHART_FPS_FRAMES * 1000 / (aNowMs - FFpsStartMs));
    if vFps < 45 then
      FChart.MaxFPS := 30
    else
      FChart.MaxFPS := 60;
  end;
end;

procedure TsgcTraderChartPanel.DoCheckHistory(aNowMs: Int64);
begin
  // the candles stream only brings the live bar: the history is asked once
  // per subscription, and again while it did not come
  if not sgcTraderChartHistoryDue(FHistoryAsked, FHistoryAskedMs, aNowMs,
    Length(FBars)) then
    Exit;
  if Hub.RequestCandles(FCandleHandle, 0, CS_SGCTRADER_CHART_HISTORY_BARS) then
  begin
    FHistoryAsked := True;
    FHistoryAskedMs := aNowMs;
  end;
end;

procedure TsgcTraderChartPanel.DoReadCandles;
var
  vCandles: TsgcTraderHubCandles;
begin
  if Hub.TryReadCandles(FCandleHandle, FCandleVersion, vCandles) then
  begin
    if (vCandles.HistoryVersion <> FHistoryVersion) or (Length(FBars) = 0) then
    begin
      FHistoryVersion := vCandles.HistoryVersion;
      DoReload;
    end
    else if vCandles.HasLast then
      DoUpdateLast(vCandles.Last);
  end
  else if FReloadPending then
    DoReload;
end;

procedure TsgcTraderChartPanel.DoReadTicker;
var
  vTicker: TsgcTraderHubTicker;
  oShown: TsgcChartSeries;
begin
  if not Hub.TryReadTicker(FTickerHandle, FTickerVersion, vTicker) then
    Exit;
  if vTicker.Ticker.Last > 0 then
    FLastPrice := vTicker.Ticker.Last;
  // perpetuals: the mark price of the funding stream
  if vTicker.HasFunding and (vTicker.Funding.MarkPrice > 0) then
    FMarkPrice := vTicker.Funding.MarkPrice;
  if (vTicker.Ticker.Bid <= 0) or (vTicker.Ticker.Ask <= 0) then
    Exit;
  oShown := DoShownSeries;
  oShown.BidAskBand.SetPrices(vTicker.Ticker.Bid, vTicker.Ticker.Ask);
  if not oShown.BidAskBand.Visible then
    oShown.BidAskBand.Visible := True;
end;

function TsgcTraderChartPanel.DoXAxis: TsgcChartAxis;
begin
  Result := FChart.Axes.Find(CS_CHART_AXIS_X);
end;

function TsgcTraderChartPanel.DoViewMinTime: Int64;
var
  oAxis: TsgcChartAxis;
begin
  Result := 0;
  oAxis := DoXAxis;
  if (Length(FBars) > 0) and oAxis.Zoomed then
    Result := sgcTraderChartXToTime(oAxis.VisibleMin, FOffsetMs);
end;

procedure TsgcTraderChartPanel.DoReload;
var
  oSeries: TsgcTraderCandleSeries;
  vWindow: TsgcTraderChartWindow;
  vNew: TArray<TsgcTraderCandle>;
  vTail: Integer;
begin
  oSeries := Hub.CandleSeries(FCandleHandle);
  FReloadPending := oSeries = nil;
  if FReloadPending then
    Exit;
  vWindow := sgcTraderChartWindowFor(oSeries.Count, CS_SGCTRADER_CHART_CAPACITY,
    oSeries.OldestOpenTime, sgcTraderChartIntervalMs(FInterval), DoViewMinTime);
  vNew := oSeries.CopyRange(vWindow.FromIndex, vWindow.Count);
  if Length(vNew) = 0 then
    Exit;
  vWindow.Count := Length(vNew);
  if Length(FBars) = 0 then
    FOffsetMs := sgcTraderChartLocalOffsetMs(vNew[High(vNew)].OpenTime);
  vTail := -1;
  if FWindow.AtNewest and vWindow.AtNewest then
    vTail := sgcTraderChartTailStart(FBars, vNew, CS_SGCTRADER_CHART_CAPACITY);
  FBars := vNew;
  FWindow := vWindow;
  FSeriesOldest := oSeries.OldestOpenTime;
  if vTail >= 0 then
    DoApplyTail(vTail)
  else
    DoFullLoad;
  if not FView.Visible and (Length(FBars) >= CS_SGCTRADER_CHART_SHOW_BARS) then
  begin
    FPlaceholder.Visible := False;
    FView.Visible := True;
  end;
end;

procedure TsgcTraderChartPanel.DoFullLoad;
var
  vX, vO, vH, vL, vC, vV: TArray<Double>;
  vBar: TsgcTraderCandle;
  i, n: Integer;
begin
  n := Length(FBars);
  if FChartType = tctHeikinAshi then
    FHA.Load(FBars)
  else
    FHA.Clear;
  SetLength(vX, n);
  SetLength(vO, n);
  SetLength(vH, n);
  SetLength(vL, n);
  SetLength(vC, n);
  SetLength(vV, n);
  for i := 0 to n - 1 do
  begin
    vBar := FBars[i];
    vX[i] := sgcTraderChartTimeToX(vBar.OpenTime, FOffsetMs);
    vO[i] := vBar.Open;
    vH[i] := vBar.High;
    vL[i] := vBar.Low;
    vC[i] := vBar.Close;
    vV[i] := vBar.Volume;
  end;
  FFitPending := True;
  FChart.BeginUpdate;
  try
    FCandle.Clear;
    FHACandle.Clear;
    FOHLC.Clear;
    FLine.Clear;
    // the market bars: the Source of the volume and the indicators
    FCandle.OHLCBuffer.AppendBatch(vX, vO, vH, vL, vC, vV);
    FCandle.Changed;
    // the indicators see appended or updated bars by their times, and the
    // bars of another symbol have the same times: compute them in full
    FIndicators.Recalculate;
    if FChartType = tctOHLC then
    begin
      FOHLC.OHLCBuffer.AppendBatch(vX, vO, vH, vL, vC, vV);
      FOHLC.Changed;
    end;
    if FChartType = tctHeikinAshi then
    begin
      for i := 0 to Min(n, FHA.Count) - 1 do
      begin
        vBar := FHA[i];
        vO[i] := vBar.Open;
        vH[i] := vBar.High;
        vL[i] := vBar.Low;
        vC[i] := vBar.Close;
      end;
      FHACandle.OHLCBuffer.AppendBatch(vX, vO, vH, vL, vC, vV);
      FHACandle.Changed;
      DoUpdateRealTag;
    end;
    if FChartType = tctLine then
      DoLoadLine;
  finally
    FChart.EndUpdate;
  end;
end;

procedure TsgcTraderChartPanel.DoLoadLine;
var
  i: Integer;
begin
  if Length(FLineX) <> Length(FBars) then
  begin
    SetLength(FLineX, Length(FBars));
    SetLength(FLineY, Length(FBars));
  end;
  for i := 0 to High(FBars) do
  begin
    FLineX[i] := sgcTraderChartTimeToX(FBars[i].OpenTime, FOffsetMs);
    FLineY[i] := FBars[i].Close;
  end;
  FLine.Clear;
  FLine.Buffer.AppendBatch(FLineX, FLineY);
  FLine.Changed;
end;

procedure TsgcTraderChartPanel.DoPushBar(aIndex: Integer);
var
  vBar: TsgcTraderCandle;
  vX: Double;
begin
  FFitPending := True;
  vBar := FBars[aIndex];
  vX := sgcTraderChartTimeToX(vBar.OpenTime, FOffsetMs);
  FCandle.UpdateLastOHLC(vX, vBar.Open, vBar.High, vBar.Low, vBar.Close,
    vBar.Volume);
  if FChartType = tctOHLC then
    FOHLC.UpdateLastOHLC(vX, vBar.Open, vBar.High, vBar.Low, vBar.Close,
      vBar.Volume);
  if (FChartType = tctHeikinAshi) and (aIndex < FHA.Count) then
  begin
    vBar := FHA[aIndex];
    FHACandle.UpdateLastOHLC(vX, vBar.Open, vBar.High, vBar.Low, vBar.Close,
      vBar.Volume);
    if aIndex = High(FBars) then
      DoUpdateRealTag;
  end;
end;

procedure TsgcTraderChartPanel.DoApplyTail(aFrom: Integer);
var
  i: Integer;
begin
  if FChartType = tctHeikinAshi then
    FHA.Load(FBars);
  FChart.BeginUpdate;
  try
    for i := aFrom to High(FBars) do
      DoPushBar(i);
    if FChartType = tctLine then
      DoLoadLine;
  finally
    FChart.EndUpdate;
  end;
end;

procedure TsgcTraderChartPanel.DoUpdateLast(const aCandle: TsgcTraderCandle);
var
  n: Integer;
begin
  n := Length(FBars);
  if (n = 0) or not FWindow.AtNewest or
    (aCandle.OpenTime < FBars[n - 1].OpenTime) then
    Exit;
  if aCandle.OpenTime > FBars[n - 1].OpenTime then
  begin
    // a new bar the history does not have yet
    DoReload;
    Exit;
  end;
  FBars[n - 1] := aCandle;
  if FChartType = tctHeikinAshi then
    FHA.UpdateLast(aCandle);
  FChart.BeginUpdate;
  try
    DoPushBar(n - 1);
    if (FChartType = tctLine) and (Length(FLineY) = n) then
    begin
      FLineY[n - 1] := aCandle.Close;
      FLine.Clear;
      FLine.Buffer.AppendBatch(FLineX, FLineY);
      FLine.Changed;
    end;
  finally
    FChart.EndUpdate;
  end;
end;

procedure TsgcTraderChartPanel.DoCheckView(aNowMs: Int64);
var
  oAxis: TsgcChartAxis;
  vMin, vMax: Double;
  vViewMin, vEnd: Int64;
  vCount: Integer;
begin
  if Length(FBars) = 0 then
    Exit;
  oAxis := DoXAxis;
  if not oAxis.Zoomed then
  begin
    // back to the newest bars (zoom reset)
    if not FWindow.AtNewest then
      DoReload;
    Exit;
  end;
  vMin := oAxis.VisibleMin;
  vMax := oAxis.VisibleMax;
  if sgcTraderChartClampSpan(vMin, vMax, sgcTraderChartIntervalDays(FInterval),
    CS_SGCTRADER_CHART_MAX_BARS) then
    oAxis.ZoomRange(vMin, vMax);
  vViewMin := sgcTraderChartXToTime(vMin, FOffsetMs);
  if vViewMin < FBars[0].OpenTime then
  begin
    if FWindow.FromIndex > 0 then
      // older bars the series already has
      DoReload
    else if sgcTraderChartBackfill(vViewMin, FSeriesOldest,
      sgcTraderChartIntervalMs(FInterval), vEnd, vCount) and
      ((FBackfillOldest <> FSeriesOldest) or
      (aNowMs - FBackfillMs >= CS_SGCTRADER_CHART_BACKFILL_RETRY_MS)) then
    begin
      Hub.RequestCandles(FCandleHandle, vEnd, vCount);
      FBackfillMs := aNowMs;
      FBackfillOldest := FSeriesOldest;
    end;
  end
  else if not FWindow.AtNewest and
    (sgcTraderChartXToTime(vMax, FOffsetMs) > FBars[High(FBars)].OpenTime) then
    DoReload;
end;

procedure TsgcTraderChartPanel.DoUpdateState;
var
  vText: string;
begin
  if FSymbol = '' then
    vText := ''
  else
    vText := FSymbol + '  ' + sgcTraderChartIntervalCaption(FInterval);
  if (FBrokerKey <> '') and not FLive then
  begin
    if FBlockReason <> '' then
      vText := vText + '  not live: ' + FBlockReason
    else
      vText := vText + '  not live';
  end;
  if FStateItem.Caption <> vText then
    FStateItem.Caption := vText;
  if FSymbol = '' then
    FPlaceholder.Caption := 'No data'
  else if not FLive then
    FPlaceholder.Caption := 'No data: ' + FSymbol + ' is not live'
  else
    FPlaceholder.Caption := 'Loading ' + FSymbol + ' ' +
      sgcTraderChartIntervalCaption(FInterval);
end;

procedure TsgcTraderChartPanel.DoSetDrawingTool(aTool: TsgcChartDrawingTool);
begin
  FChart.Interaction.DrawingTool := aTool;
  // Esc reaches the view only when it has the focus
  if (aTool <> cdtNone) and FView.Visible and FView.CanFocus then
    FView.SetFocus;
  DoSyncDrawingTool;
end;

procedure TsgcTraderChartPanel.DoSyncDrawingTool;
var
  i: Integer;
  oItem: TsgcToolbarItem;
begin
  for i := 0 to FToolbar.Items.Count - 1 do
  begin
    oItem := FToolbar.Items[i];
    if (oItem.Kind = tikToggle) and (oItem.Tag >= CS_CHART_TAG_DRAW) then
      oItem.Down := oItem.Tag - CS_CHART_TAG_DRAW = Ord
        (FChart.Interaction.DrawingTool);
  end;
end;

procedure TsgcTraderChartPanel.OnViewKeyDown(Sender: TObject; var Key: Word;
  Shift: TShiftState);
var
  vIndex: Integer;
begin
  // an order line goes only with its order (cancel box or menu)
  if (Key = VK_DELETE) and (DoOrderIdOf(FChart.Drawings.Selected) <> '') then
  begin
    Key := 0;
    Exit;
  end;
  if Key <> VK_ESCAPE then
    Exit;
  if FChart.Interaction.DragMode = cdmDrawCreate then
  begin
    // the drawing in progress is the selected one; the release that
    // follows finds no drawing and creates nothing
    vIndex := FChart.Drawings.Selected;
    if (vIndex >= 0) and (vIndex < FChart.Drawings.Count) then
    begin
      FChart.Drawings.Selected := -1;
      FChart.Drawings.Delete(vIndex);
    end;
    FChart.Interaction.DrawingTool := cdtNone;
    Key := 0;
  end
  else if FChart.Interaction.DrawingTool <> cdtNone then
  begin
    FChart.Interaction.DrawingTool := cdtNone;
    Key := 0;
  end;
  DoSyncDrawingTool;
end;

procedure TsgcTraderChartPanel.OnDrawMenuDelete(Sender: TObject);
begin
  FChart.Interaction.DeleteSelectedDrawing;
end;

procedure TsgcTraderChartPanel.OnDrawMenuDeleteAll(Sender: TObject);
var
  i: Integer;
begin
  // the drawings of the user; the order lines stay
  FChart.Drawings.Selected := -1;
  FChart.Drawings.BeginUpdate;
  try
    for i := FChart.Drawings.Count - 1 downto 0 do
      if sgcTraderChartDrawingSaved(FChart.Drawings[i].Key) then
        FChart.Drawings.Delete(i);
  finally
    FChart.Drawings.EndUpdate;
  end;
end;

procedure TsgcTraderChartPanel.DoCheckDrawings(aNowMs: Int64);
begin
  if (FBrokerKey <> FDrawingsBroker) or (FSymbol <> FDrawingsSymbol) then
    DoSwitchDrawings(aNowMs);
  // the chart goes back to cdtNone after one drawing
  if (FChart.Interaction.DrawingTool = cdtNone) and
    (FChart.Interaction.DragMode = cdmNone) and FDrawingsChanged then
    DoSyncDrawingTool;
  // the X of a drawing needs FOffsetMs, known once bars are loaded
  if Length(FBars) = 0 then
    Exit;
  // an add, a move end or a delete: read once the mouse is released
  if FDrawingsApplied and FDrawingsChanged and
    (FChart.Interaction.DragMode = cdmNone) then
  begin
    FDrawingsChanged := False;
    DoReadDrawings;
    if sgcTraderChartDrawingsToJSON(FDrawings) <> FDrawingsText then
      FDrawingSaver.Changed;
  end;
  if not FDrawingsApplied or (FDrawingsOffsetMs <> FOffsetMs) then
    DoApplyDrawings;
  if FDrawingSaver.Due(aNowMs) then
    DoSaveDrawings(aNowMs);
end;

procedure TsgcTraderChartPanel.DoSwitchDrawings(aNowMs: Int64);
var
  vList: TsgcTraderChartDrawings;
begin
  // the pending change of the previous symbol
  if FDrawingsChanged and FDrawingsApplied then
    DoReadDrawings;
  if (FDrawingsFile <> '') and (FDrawingsChanged or FDrawingSaver.Dirty) then
    DoSaveDrawings(aNowMs);
  FDrawingsChanged := False;
  FDrawingsBroker := FBrokerKey;
  FDrawingsSymbol := FSymbol;
  FDrawings := nil;
  FDrawingsText := '';
  FDrawingsFile := '';
  if (FBrokerKey <> '') and (FSymbol <> '') then
  begin
    FDrawingsFile := TPath.Combine
      (TPath.Combine(TPath.Combine(sgcTraderDataFolder, 'charts'),
      CS_SGCTRADER_CHART_DRAWINGS_FOLDER),
      sgcTraderChartDrawingsFileName(FBrokerKey, FSymbol));
    try
      if TFile.Exists(FDrawingsFile) and sgcTraderChartDrawingsFromJSON
        (TEncoding.UTF8.GetString(TFile.ReadAllBytes(FDrawingsFile)), vList)
      then
        FDrawings := vList;
    except
      // an unreadable file shows no drawings; the next save replaces it
      FDrawings := nil;
    end;
    FDrawingsText := sgcTraderChartDrawingsToJSON(FDrawings);
  end;
  // the chart items of the previous symbol go now, the new ones once the
  // bars give FOffsetMs
  FDrawingsApplying := True;
  try
    FChart.Drawings.Selected := -1;
    FChart.Drawings.Clear;
  finally
    FDrawingsApplying := False;
  end;
  FDrawingsApplied := False;
  FOrdersDirty := True;
end;

procedure TsgcTraderChartPanel.DoApplyDrawings;
var
  i: Integer;
  oItem: TsgcChartDrawing;
begin
  FDrawingsApplying := True;
  try
    FChart.Drawings.BeginUpdate;
    try
      FChart.Drawings.Selected := -1;
      FChart.Drawings.Clear;
      for i := 0 to High(FDrawings) do
      begin
        oItem := FChart.Drawings.Add;
        oItem.Kind := CS_CHART_DRAW_KINDS[FDrawings[i].Kind];
        oItem.AxisX := CS_CHART_AXIS_X;
        oItem.AxisY := CS_CHART_AXIS_PRICE;
        oItem.Color := TsgcUIColor(FDrawings[i].Color);
        oItem.SetAnchors(sgcTraderChartTimeToX(FDrawings[i].Time1, FOffsetMs),
          FDrawings[i].Price1, sgcTraderChartTimeToX(FDrawings[i].Time2,
          FOffsetMs), FDrawings[i].Price2);
      end;
    finally
      FChart.Drawings.EndUpdate;
    end;
  finally
    FDrawingsApplying := False;
  end;
  FDrawingsApplied := True;
  FDrawingsOffsetMs := FOffsetMs;
  FOrdersDirty := True;
end;

procedure TsgcTraderChartPanel.DoReadDrawings;
var
  i, n: Integer;
  k: TsgcTraderChartDrawingKind;
  oItem: TsgcChartDrawing;
  vFound: Boolean;
begin
  SetLength(FDrawings, FChart.Drawings.Count);
  n := 0;
  FDrawingsApplying := True;
  try
    for i := 0 to FChart.Drawings.Count - 1 do
    begin
      oItem := FChart.Drawings[i];
      // order lines are never saved
      if not sgcTraderChartDrawingSaved(oItem.Key) then
        Continue;
      vFound := False;
      k := tdkHorizontalLine;
      while not vFound and (k <= High(TsgcTraderChartDrawingKind)) do
        if CS_CHART_DRAW_KINDS[k] = oItem.Kind then
          vFound := True
        else
          k := Succ(k);
      if not vFound then
        Continue;
      // a new drawing gets the colour of its kind
      if oItem.Color = 0 then
        oItem.Color := TsgcUIColor(sgcTraderChartDrawingDefaultColor(k));
      FDrawings[n].Kind := k;
      FDrawings[n].Time1 := sgcTraderChartXToTime(oItem.X1, FDrawingsOffsetMs);
      FDrawings[n].Price1 := oItem.Y1;
      FDrawings[n].Time2 := sgcTraderChartXToTime(oItem.X2, FDrawingsOffsetMs);
      FDrawings[n].Price2 := oItem.Y2;
      FDrawings[n].Color := Cardinal(oItem.Color);
      Inc(n);
    end;
  finally
    FDrawingsApplying := False;
  end;
  SetLength(FDrawings, n);
end;

procedure TsgcTraderChartPanel.DoSaveDrawings(aNowMs: Int64);
var
  vText: string;
begin
  FDrawingSaver.Written(aNowMs);
  if FDrawingsFile = '' then
    Exit;
  vText := sgcTraderChartDrawingsToJSON(FDrawings);
  if vText = FDrawingsText then
    Exit;
  try
    ForceDirectories(ExtractFilePath(FDrawingsFile));
    TFile.WriteAllBytes(FDrawingsFile, TEncoding.UTF8.GetBytes(vText));
    FDrawingsText := vText;
  except
    // drawings that cannot be written are not worth an error dialog
  end;
end;

function TsgcTraderChartPanel.DoDrawingIndex(const aKey: string): Integer;
var
  i: Integer;
begin
  Result := -1;
  for i := 0 to FChart.Drawings.Count - 1 do
    if FChart.Drawings[i].Key = aKey then
      Exit(i);
end;

function TsgcTraderChartPanel.DoOrderIdOf(aIndex: Integer): string;
begin
  if (aIndex >= 0) and (aIndex < FChart.Drawings.Count) then
    Result := sgcTraderChartOrderIdOfKey(FChart.Drawings[aIndex].Key)
  else
    Result := '';
end;

function TsgcTraderChartPanel.DoFindOrder(const aClientOrderId: string;
  out aOrder: TsgcTraderOrder): Boolean;
var
  i: Integer;
begin
  for i := 0 to High(FOrders) do
    if FOrders[i].ClientOrderId = aClientOrderId then
    begin
      aOrder := FOrders[i];
      Exit(True);
    end;
  aOrder := Default (TsgcTraderOrder);
  Result := False;
end;

function TsgcTraderChartPanel.DoConfirmDialog(const aTitle,
  aText: string): Boolean;
var
  oDialog: TsgcVCLTaskDialog;
begin
  if Assigned(FConfirm) then
    Exit(FConfirm(aTitle, aText));
  oDialog := TsgcVCLTaskDialog.Create(nil);
  try
    oDialog.Caption := 'sgcTrader';
    oDialog.Title := aTitle;
    oDialog.Text := aText;
    oDialog.Icon := dicWarning;
    oDialog.CommonButtons := [dcbYes, dcbNo];
    oDialog.DefaultButton := dcbNo;
    Result := oDialog.Execute(Handle) and (oDialog.ModalResult = mrYes);
  finally
    oDialog.Free;
  end;
end;

function TsgcTraderChartPanel.DoAmendOrder(const aClientOrderId: string;
  const aNewPrice: TsgcTraderDecimal): Boolean;
var
  vOrder: TsgcTraderOrder;
  vResult: TsgcTraderHubResult;
  vPending: TsgcTraderChartOrderPending;
begin
  Result := False;
  if not DoFindOrder(aClientOrderId, vOrder) then
    Exit;
  vResult := Hub.AmendOrder(FBrokerKey, aClientOrderId, aNewPrice,
    vOrder.Qty, False);
  if vResult.Refusal = hrConfirm then
  begin
    if not DoConfirmDialog('Amend the order?',
      FSymbol + '  ' + sgcTraderChartOrderText(vOrder, vOrder.Price, FDecimals,
      FQtyDecimals, '') + sLineBreak + 'New price ' + aNewPrice.ToStringScale
      (FDecimals) + sLineBreak + sLineBreak + vResult.Reason) then
      Exit;
    vResult := Hub.AmendOrder(FBrokerKey, aClientOrderId, aNewPrice,
      vOrder.Qty, True);
  end;
  if not vResult.Accepted then
  begin
    DoNotify(tnkWarning, 'Amend refused', vResult.Reason);
    Exit;
  end;
  // the dialog runs a message loop: the frames may have moved on
  vPending := Default (TsgcTraderChartOrderPending);
  vPending.ClientOrderId := aClientOrderId;
  vPending.Command := tocAmend;
  vPending.Price := aNewPrice;
  vPending.UpdateTime := vOrder.UpdateTime;
  vPending.SinceMs := FFrameMs;
  if sgcTraderChartOrderPendingIndex(FPending, aClientOrderId) < 0 then
    FPending := FPending + [vPending];
  FOrdersDirty := True;
  Result := True;
end;

function TsgcTraderChartPanel.DoOrderLineDrop(aIndex: Integer;
  aNewY: Double): Boolean;
var
  vId: string;
  vOrder: TsgcTraderOrder;
  vNew: TsgcTraderDecimal;
begin
  Result := False;
  vId := DoOrderIdOf(aIndex);
  if (vId = '') or not FHasInstrument or not DoFindOrder(vId, vOrder) or
    not sgcTraderChartOrderCanAmend(vOrder) or
    (sgcTraderChartOrderPendingIndex(FPending, vId) >= 0) then
    Exit;
  // the same price after the snap: nothing to do, the line stays put
  if sgcTraderChartOrderDrop(aNewY, vOrder.Price, FPriceTick, FDecimals, vNew)
    <> todAmend then
    Exit;
  Result := DoAmendOrder(vId, vNew);
end;

procedure TsgcTraderChartPanel.DoOrderLineCancel(aIndex: Integer);
var
  vId: string;
  vOrder: TsgcTraderOrder;
  vPrice: TsgcTraderDecimal;
  vResult: TsgcTraderHubResult;
  vPending: TsgcTraderChartOrderPending;
  p: Integer;
begin
  vId := DoOrderIdOf(aIndex);
  if (vId = '') or not DoFindOrder(vId, vOrder) then
    Exit;
  p := sgcTraderChartOrderPendingIndex(FPending, vId);
  if (p >= 0) and (FPending[p].Command = tocCancel) then
    Exit;
  sgcTraderChartOrderLinePrice(vOrder, vPrice);
  if not DoConfirmDialog('Cancel the order?',
    FSymbol + '  ' + sgcTraderChartOrderText(vOrder, vPrice, FDecimals,
    FQtyDecimals, '')) then
    Exit;
  vResult := Hub.CancelOrder(FBrokerKey, vId);
  if not vResult.Accepted then
  begin
    DoNotify(tnkWarning, 'Cancel refused', vResult.Reason);
    Exit;
  end;
  // the line stays until the order leaves the open orders
  vPending := Default (TsgcTraderChartOrderPending);
  vPending.ClientOrderId := vId;
  vPending.Command := tocCancel;
  vPending.UpdateTime := vOrder.UpdateTime;
  vPending.SinceMs := FFrameMs;
  p := sgcTraderChartOrderPendingIndex(FPending, vId);
  if p >= 0 then
    FPending[p] := vPending
  else
    FPending := FPending + [vPending];
  FOrdersDirty := True;
end;

procedure TsgcTraderChartPanel.OnChartDrawingDragStart(Sender: TObject;
  aIndex: Integer; var aAllow: Boolean);
var
  vId, vKey: string;
  vOrder: TsgcTraderOrder;
  vPosition: TsgcTraderPosition;
begin
  vId := DoOrderIdOf(aIndex);
  if vId <> '' then
    aAllow := FHasInstrument and DoFindOrder(vId, vOrder) and
      sgcTraderChartOrderCanAmend(vOrder) and
      (sgcTraderChartOrderPendingIndex(FPending, vId) < 0)
  else if (aIndex >= 0) and (aIndex < FChart.Drawings.Count) then
  begin
    vKey := FChart.Drawings[aIndex].Key;
    // the position line drags a bracket, the liquidation line is fixed
    if sgcTraderChartIsPositionKey(vKey) then
      aAllow := FHasInstrument and (FPositionPendingMs = 0) and
        DoFindPosition(vPosition)
    else if sgcTraderChartIsLiqKey(vKey) then
      aAllow := False;
  end;
end;

procedure TsgcTraderChartPanel.OnChartDrawingDragging(Sender: TObject;
  aIndex: Integer; aX, aY: Double);
var
  vPosition: TsgcTraderPosition;
  vDrop: TsgcTraderChartBracketDrop;
  vText: string;
  oItem: TsgcChartDrawing;
begin
  if (aIndex < 0) or (aIndex >= FChart.Drawings.Count) then
    Exit;
  oItem := FChart.Drawings[aIndex];
  if not sgcTraderChartIsPositionKey(oItem.Key) or not DoFindPosition(vPosition)
  then
    Exit;
  // the preview of the bracket under the cursor, the position label at the
  // entry
  vDrop := sgcTraderChartBracketDrop(vPosition, aY, FPriceTick, FDecimals,
    DoTriggerPrice, DoSettleAsset);
  if vDrop.Kind = tcbNone then
    vText := sgcTraderChartPositionText(vPosition, DoPositionPrice, FDecimals,
      FQtyDecimals, DoSettleAsset)
  else
    vText := vDrop.Text;
  if oItem.Text <> vText then
    oItem.Text := vText;
end;

procedure TsgcTraderChartPanel.OnChartDrawingDragEnd(Sender: TObject;
  aIndex: Integer; aOldX, aOldY, aNewX, aNewY: Double; var aAccept: Boolean);
var
  vKey: string;
begin
  vKey := '';
  if (aIndex >= 0) and (aIndex < FChart.Drawings.Count) then
    vKey := FChart.Drawings[aIndex].Key;
  if DoOrderIdOf(aIndex) <> '' then
    aAccept := DoOrderLineDrop(aIndex, aNewY)
  else if sgcTraderChartIsPositionKey(vKey) then
  begin
    // the position line always goes back to the entry, the next sync puts
    // its label back
    aAccept := False;
    FPositionDirty := True;
    DoPositionLineDrop(aIndex, aNewY);
  end
  else if sgcTraderChartIsLiqKey(vKey) then
    aAccept := False
  else if aAccept and not FDrawingsApplying then
    FDrawingsChanged := True;
end;

procedure TsgcTraderChartPanel.OnChartDrawingClick(Sender: TObject;
  aIndex: Integer; aPart: TsgcChartDrawingPart);
begin
  if aPart <> cdpCancel then
    Exit;
  if DoOrderIdOf(aIndex) <> '' then
    DoOrderLineCancel(aIndex)
  else if (aIndex >= 0) and (aIndex < FChart.Drawings.Count) and
    sgcTraderChartIsPositionKey(FChart.Drawings[aIndex].Key) then
    DoPositionLineClose(aIndex);
end;

procedure TsgcTraderChartPanel.OnChartDrawingCreated(Sender: TObject;
  aIndex: Integer);
begin
  if FDrawingsApplying or (aIndex < 0) or (aIndex >= FChart.Drawings.Count) then
    Exit;
  if sgcTraderChartDrawingSaved(FChart.Drawings[aIndex].Key) then
    FDrawingsChanged := True;
end;

procedure TsgcTraderChartPanel.OnChartDrawingRemoved(Sender: TObject;
  aIndex: Integer; const aKey: string);
begin
  if FDrawingsApplying then
    Exit;
  // an order line goes only with its order: the next sync adds it again
  if not sgcTraderChartDrawingSaved(aKey) then
  begin
    FOrdersDirty := True;
    FPositionDirty := True;
  end
  else
    FDrawingsChanged := True;
end;

procedure TsgcTraderChartPanel.OnChartDrawingContextMenu(Sender: TObject;
  aIndex: Integer; aPart: TsgcChartDrawingPart; X, Y: Double;
  var aHandled: Boolean);
var
  vPoint: TPoint;
  vOrder: TsgcTraderOrder;
begin
  if (aIndex < 0) or (aIndex >= FChart.Drawings.Count) then
    Exit;
  aHandled := True;
  // the position and liquidation lines have no menu
  if not sgcTraderChartDrawingSaved(FChart.Drawings[aIndex].Key) and
    (DoOrderIdOf(aIndex) = '') then
    Exit;
  vPoint := FView.ClientToScreen(Point(Round(X), Round(Y)));
  FMenuOrderId := DoOrderIdOf(aIndex);
  if FMenuOrderId <> '' then
  begin
    FOrderMenu.Items[1].Enabled := (FLastPrice > 0) and
      DoFindOrder(FMenuOrderId, vOrder) and sgcTraderChartOrderCanAmend(vOrder)
      and (sgcTraderChartOrderPendingIndex(FPending, FMenuOrderId) < 0);
    FOrderMenu.Popup(vPoint.X, vPoint.Y);
  end
  else
  begin
    FChart.Drawings.Selected := aIndex;
    FDrawMenu.Popup(vPoint.X, vPoint.Y);
  end;
end;

function TsgcTraderChartPanel.DoRequestsAt(X, Y: Integer;
  out aRequests: TsgcTraderChartOrderRequests): Boolean;
var
  oAxis: TsgcChartAxis;
  vPlot: TsgcUIRect;
  vPrice: TsgcTraderDecimal;
begin
  aRequests := nil;
  Result := False;
  if not FHasInstrument or not FView.Visible or
    (FChart.Interaction.DrawingTool <> cdtNone) then
    Exit;
  oAxis := FChart.Axes.Find(CS_CHART_AXIS_PRICE);
  if oAxis = nil then
    Exit;
  // the price pane only: the volume pane and the axes ask nothing
  vPlot := FChart.AxisPlotRect(oAxis);
  if (vPlot.Bottom <= vPlot.Top) or (X < vPlot.Left) or (X > vPlot.Right) or
    (Y < vPlot.Top) or (Y > vPlot.Bottom) then
    Exit;
  if not sgcTraderChartRequestPrice(oAxis.PixelToValue(Y, vPlot.Top,
    vPlot.Bottom - vPlot.Top), FPriceTick, FDecimals, vPrice) then
    Exit;
  aRequests := sgcTraderChartOrderRequests(vPrice, FDecimals, FLastPrice,
    FOrderKinds);
  Result := Length(aRequests) > 0;
end;

procedure TsgcTraderChartPanel.DoOrderRequest(const aRequest
  : TsgcTraderChartOrderRequest);
begin
  if aRequest.Enabled and Assigned(FOnOrderRequest) then
    FOnOrderRequest(Self, aRequest.Side, aRequest.OrderType, aRequest.Price);
end;

function TsgcTraderChartPanel.PreparePlotMenu(X, Y: Integer): Boolean;
var
  i: Integer;
  oItem: TMenuItem;
begin
  FPlotMenu.Items.Clear;
  FMenuRequests := nil;
  Result := False;
  if not Assigned(FOnOrderRequest) or not DoRequestsAt(X, Y, FMenuRequests) then
    Exit;
  for i := 0 to High(FMenuRequests) do
  begin
    oItem := TMenuItem.Create(FPlotMenu);
    oItem.Caption := FMenuRequests[i].Caption;
    // a disabled item says why
    if not FMenuRequests[i].Enabled and (FMenuRequests[i].Hint <> '') then
      oItem.Caption := oItem.Caption + '  (' + FMenuRequests[i].Hint + ')';
    oItem.Hint := FMenuRequests[i].Hint;
    oItem.Enabled := FMenuRequests[i].Enabled;
    oItem.Tag := i;
    oItem.OnClick := OnPlotMenuClick;
    FPlotMenu.Items.Add(oItem);
  end;
  Result := True;
end;

procedure TsgcTraderChartPanel.OnPlotMenuClick(Sender: TObject);
var
  i: Integer;
begin
  if not(Sender is TMenuItem) then
    Exit;
  i := TMenuItem(Sender).Tag;
  if (i >= 0) and (i <= High(FMenuRequests)) then
    DoOrderRequest(FMenuRequests[i]);
end;

procedure TsgcTraderChartPanel.OnViewContextPopup(Sender: TObject;
  MousePos: TPoint; var Handled: Boolean);
var
  vPoint: TPoint;
begin
  // a drawing under the cursor has its own menu (OnDrawingContextMenu); the
  // keyboard menu, (-1, -1), has no price
  if Handled or (MousePos.X < 0) or (MousePos.Y < 0) or
    not PreparePlotMenu(MousePos.X, MousePos.Y) then
    Exit;
  Handled := True;
  vPoint := FView.ClientToScreen(MousePos);
  FPlotMenu.Popup(vPoint.X, vPoint.Y);
end;

procedure TsgcTraderChartPanel.OnViewMouseDown(Sender: TObject;
  Button: TMouseButton; Shift: TShiftState; X, Y: Integer);
var
  vPart: TsgcChartDrawingPart;
begin
  // Ctrl+click on the plot, not on a drawing: the request goes on mouse up
  FCtrlClick := (Button = mbLeft) and (ssCtrl in Shift) and
    (FChart.Interaction.DrawingTool = cdtNone) and
    (FChart.Drawings.HitTestPart(FChart.PlotX(X, Y), Y, vPart) < 0);
  FCtrlClickPoint := Point(X, Y);
end;

procedure TsgcTraderChartPanel.OnViewMouseUp(Sender: TObject;
  Button: TMouseButton; Shift: TShiftState; X, Y: Integer);
const
  CS_CLICK_SLOP = 4;
var
  vRequests: TsgcTraderChartOrderRequests;
  vRequest: TsgcTraderChartOrderRequest;
begin
  if not FCtrlClick or (Button <> mbLeft) then
    Exit;
  FCtrlClick := False;
  // a Ctrl+drag is not a click
  if (Abs(X - FCtrlClickPoint.X) > CS_CLICK_SLOP) or
    (Abs(Y - FCtrlClickPoint.Y) > CS_CLICK_SLOP) or not Assigned(FOnOrderRequest)
  then
    Exit;
  if DoRequestsAt(X, Y, vRequests) and sgcTraderChartNaturalRequest(vRequests,
    vRequest) then
    DoOrderRequest(vRequest);
end;

procedure TsgcTraderChartPanel.OnOrderMenuCancel(Sender: TObject);
begin
  if FMenuOrderId <> '' then
    DoOrderLineCancel(DoDrawingIndex(sgcTraderChartOrderKey(FMenuOrderId)));
end;

procedure TsgcTraderChartPanel.OnOrderMenuLastPrice(Sender: TObject);
var
  vOrder: TsgcTraderOrder;
  vNew: TsgcTraderDecimal;
begin
  if (FMenuOrderId = '') or (FLastPrice <= 0) or not FHasInstrument or
    not DoFindOrder(FMenuOrderId, vOrder) or not sgcTraderChartOrderCanAmend
    (vOrder) or (sgcTraderChartOrderPendingIndex(FPending, FMenuOrderId) >= 0)
  then
    Exit;
  if sgcTraderChartOrderDrop(FLastPrice, vOrder.Price, FPriceTick, FDecimals,
    vNew) = todAmend then
    DoAmendOrder(FMenuOrderId, vNew);
end;

procedure TsgcTraderChartPanel.DoCheckOrders(aNowMs: Int64);
var
  vAccount: TsgcTraderHubAccount;
  vOrder: TsgcTraderOrder;
  vFound: Boolean;
  vPosition: TsgcTraderPosition;
  i: Integer;
begin
  if FBrokerKey <> FOrdersBroker then
  begin
    FOrdersBroker := FBrokerKey;
    FAccountVersion := 0;
    FOrders := nil;
    FPending := nil;
    FPositions := nil;
    FPositionPendingMs := 0;
    FOrdersDirty := True;
    FPositionDirty := True;
  end;
  if FBrokerKey = '' then
    Exit;
  // the lines follow the account version only
  if Hub.TryReadAccount(FBrokerKey, FAccountVersion, vAccount) then
  begin
    FOrders := vAccount.OpenOrders;
    FPositions := vAccount.Positions;
    FOrdersDirty := True;
    FPositionDirty := True;
  end;
  // a command in flight ends when the account answers or the time runs out
  for i := High(FPending) downto 0 do
  begin
    vFound := DoFindOrder(FPending[i].ClientOrderId, vOrder);
    if sgcTraderChartOrderPendingState(FPending[i], vFound, vOrder, aNowMs) <> topWaiting
    then
    begin
      System.Delete(FPending, i, 1);
      FOrdersDirty := True;
    end;
  end;
  // never under a drag: the dragged line keeps its place
  if FOrdersDirty and FHasInstrument and (FChart.Interaction.DragMode = cdmNone)
  then
  begin
    FOrdersDirty := False;
    DoSyncOrderLines;
  end;
  // a close ends when the position goes, a bracket when the open orders
  // change, both when the time runs out
  if (FPositionPendingMs <> 0) and
    ((aNowMs - FPositionPendingMs >= CS_SGCTRADER_CHART_ORDER_PENDING_MS) or
    (FPositionPendingClose and not DoFindPosition(vPosition)) or
    (not FPositionPendingClose and (Length(FOrders) <> FPositionPendingOrders)))
  then
  begin
    FPositionPendingMs := 0;
    FPositionDirty := True;
  end;
  // the label follows the price at most 4 times a second, never under a drag
  if FHasInstrument and (FChart.Interaction.DragMode = cdmNone) and
    (FPositionDirty or (aNowMs - FPositionMs >=
    CS_SGCTRADER_CHART_POSITION_LABEL_MS)) then
  begin
    FPositionDirty := False;
    FPositionMs := aNowMs;
    DoSyncPositionLines;
  end;
end;

procedure TsgcTraderChartPanel.DoSyncOrderLines;
var
  vColors: TsgcTraderChartColors;
  vWanted: TsgcTraderChartOrderLines;
  vCurrent: TArray<TsgcTraderChartLineState>;
  vChanges: TsgcTraderChartOrderLineChanges;
  vLine: TsgcTraderChartOrderLine;
  i, j: Integer;
  vX, vY: Double;
  oItem: TsgcChartDrawing;
begin
  vColors := DoChartColors;
  vWanted := sgcTraderChartOrderLines(FOrders, FSymbol, FPending, FDecimals,
    FQtyDecimals, Cardinal(vColors.Up), Cardinal(vColors.Down), FPositions);
  SetLength(vCurrent, FChart.Drawings.Count);
  for i := 0 to FChart.Drawings.Count - 1 do
  begin
    oItem := FChart.Drawings[i];
    vCurrent[i].Key := oItem.Key;
    vCurrent[i].Text := oItem.Text;
    vCurrent[i].Price := oItem.Y1;
    vCurrent[i].Color := Cardinal(oItem.Color);
    vCurrent[i].Dashed := oItem.Dash <> cddSolid;
    vCurrent[i].Amendable := not oItem.Locked;
  end;
  vChanges := sgcTraderChartOrderLinesDiff(vCurrent, vWanted);
  if Length(vChanges) = 0 then
    Exit;
  if Length(FBars) > 0 then
    vX := sgcTraderChartTimeToX(FBars[High(FBars)].OpenTime, FOffsetMs)
  else
    vX := 0;
  FDrawingsApplying := True;
  try
    FChart.Drawings.BeginUpdate;
    try
      for i := 0 to High(vChanges) do
      begin
        j := DoDrawingIndex(vChanges[i].Key);
        if vChanges[i].Action = tolRemove then
        begin
          if j >= 0 then
          begin
            if FChart.Drawings.Selected >= j then
              FChart.Drawings.Selected := -1;
            FChart.Drawings.Delete(j);
          end;
          Continue;
        end;
        vLine := vChanges[i].Line;
        vY := vLine.Price.ToDouble;
        if j < 0 then
        begin
          oItem := FChart.Drawings.Add;
          oItem.Kind := cdkHorizontalLine;
          oItem.AxisX := CS_CHART_AXIS_X;
          oItem.AxisY := CS_CHART_AXIS_PRICE;
          oItem.Key := vLine.Key;
          oItem.TextPosition := ctpRight;
          oItem.ShowAxisLabel := True;
          oItem.CancelButton := True;
          oItem.SetAnchors(vX, vY, vX, vY);
        end
        else
        begin
          oItem := FChart.Drawings[j];
          oItem.SetAnchors(oItem.X1, vY, oItem.X2, vY);
        end;
        oItem.Text := vLine.Text;
        oItem.Color := TsgcUIColor(vLine.Color);
        if vLine.Dashed then
          oItem.Dash := cddDash
        else
          oItem.Dash := cddSolid;
        oItem.Locked := not vLine.Amendable;
        oItem.SnapStep := FPriceTick.ToDouble;
      end;
    finally
      FChart.Drawings.EndUpdate;
    end;
  finally
    FDrawingsApplying := False;
  end;
end;

function TsgcTraderChartPanel.DoFindPosition(out aPosition
  : TsgcTraderPosition): Boolean;
begin
  Result := sgcTraderChartFindPosition(FPositions, FSymbol, aPosition);
end;

function TsgcTraderChartPanel.DoPositionPrice: Double;
begin
  if FMarkPrice > 0 then
    Result := FMarkPrice
  else
    Result := FLastPrice;
end;

function TsgcTraderChartPanel.DoTriggerPrice: Double;
begin
  if FLastPrice > 0 then
    Result := FLastPrice
  else
    Result := FMarkPrice;
end;

function TsgcTraderChartPanel.DoSettleAsset: string;
var
  vSymbol: TsgcTraderSymbol;
begin
  Result := '';
  if TsgcTraderSymbol.TryParse(FSymbol, vSymbol) then
  begin
    if vSymbol.Settle <> '' then
      Result := vSymbol.Settle
    else
      Result := vSymbol.Quote;
  end;
end;

procedure TsgcTraderChartPanel.DoStartPositionPending(aClose: Boolean);
begin
  if FFrameMs > 0 then
    FPositionPendingMs := FFrameMs
  else
    FPositionPendingMs := 1;
  FPositionPendingClose := aClose;
  FPositionPendingOrders := Length(FOrders);
  FOrdersDirty := True;
  FPositionDirty := True;
end;

procedure TsgcTraderChartPanel.DoRemoveTradeLines(const aPrefix, aKeep: string);
var
  i: Integer;
begin
  for i := FChart.Drawings.Count - 1 downto 0 do
    if FChart.Drawings[i].Key.StartsWith(aPrefix) and
      (FChart.Drawings[i].Key <> aKeep) then
    begin
      FDrawingsApplying := True;
      try
        if FChart.Drawings.Selected >= i then
          FChart.Drawings.Selected := -1;
        FChart.Drawings.Delete(i);
      finally
        FDrawingsApplying := False;
      end;
    end;
end;

procedure TsgcTraderChartPanel.DoApplyTradeLine(const aKey, aText: string;
  const aPrice: TsgcTraderDecimal; aColor: Cardinal;
  aDash: TsgcChartDrawingDash; aLocked, aPositionStyle: Boolean);
var
  j: Integer;
  vX, vY: Double;
  oItem: TsgcChartDrawing;
begin
  vY := aPrice.ToDouble;
  j := DoDrawingIndex(aKey);
  // only when something changed: the label at most 4 times a second
  if j >= 0 then
  begin
    oItem := FChart.Drawings[j];
    if (oItem.Text = aText) and (oItem.Y1 = vY) and
      (Cardinal(oItem.Color) = aColor) and (oItem.Locked = aLocked) then
      Exit;
  end;
  FDrawingsApplying := True;
  try
    FChart.Drawings.BeginUpdate;
    try
      if j < 0 then
      begin
        if Length(FBars) > 0 then
          vX := sgcTraderChartTimeToX(FBars[High(FBars)].OpenTime, FOffsetMs)
        else
          vX := 0;
        oItem := FChart.Drawings.Add;
        oItem.Kind := cdkHorizontalLine;
        oItem.AxisX := CS_CHART_AXIS_X;
        oItem.AxisY := CS_CHART_AXIS_PRICE;
        oItem.Key := aKey;
        oItem.TextPosition := ctpRight;
        // the position line: axis tag and cancel box (close)
        oItem.ShowAxisLabel := aPositionStyle;
        oItem.CancelButton := aPositionStyle;
        oItem.Dash := aDash;
        oItem.SetAnchors(vX, vY, vX, vY);
      end
      else
      begin
        oItem := FChart.Drawings[j];
        if oItem.Y1 <> vY then
          oItem.SetAnchors(oItem.X1, vY, oItem.X2, vY);
      end;
      oItem.Text := aText;
      oItem.Color := TsgcUIColor(aColor);
      oItem.Locked := aLocked;
      oItem.SnapStep := FPriceTick.ToDouble;
    finally
      FChart.Drawings.EndUpdate;
    end;
  finally
    FDrawingsApplying := False;
  end;
end;

procedure TsgcTraderChartPanel.DoSyncPositionLines;
var
  vColors: TsgcTraderChartColors;
  vLine: TsgcTraderChartPositionLine;
  vLiq: TsgcTraderChartLiqLine;
begin
  vColors := DoChartColors;
  if sgcTraderChartPositionLineOf(FPositions, FSymbol, DoPositionPrice,
    FDecimals, FQtyDecimals, DoSettleAsset, Cardinal(vColors.Up),
    Cardinal(vColors.Down), Cardinal(vColors.Line), vLine) then
  begin
    DoRemoveTradeLines(CS_SGCTRADER_CHART_POSITION_KEY, vLine.Key);
    // locked while a close or a bracket of the chart is in flight
    DoApplyTradeLine(vLine.Key, vLine.Text, vLine.Price, vLine.Color, cddSolid,
      FPositionPendingMs <> 0, True);
  end
  else
    DoRemoveTradeLines(CS_SGCTRADER_CHART_POSITION_KEY, '');
  if sgcTraderChartLiqLineOf(FPositions, FSymbol, FDecimals, vLiq) then
  begin
    DoRemoveTradeLines(CS_SGCTRADER_CHART_LIQ_KEY, vLiq.Key);
    DoApplyTradeLine(vLiq.Key, vLiq.Text, vLiq.Price, Cardinal(vColors.Down),
      cddDot, True, False);
  end
  else
    DoRemoveTradeLines(CS_SGCTRADER_CHART_LIQ_KEY, '');
end;

function TsgcTraderChartPanel.DoPositionLineDrop(aIndex: Integer;
  aNewY: Double): Boolean;
var
  vPosition: TsgcTraderPosition;
  vDrop: TsgcTraderChartBracketDrop;
  vOrder: TsgcTraderOrder;
  vResult: TsgcTraderHubResult;
  vName, vKind, vText: string;
begin
  Result := False;
  if (aIndex < 0) or (aIndex >= FChart.Drawings.Count) or
    not sgcTraderChartIsPositionKey(FChart.Drawings[aIndex].Key) or
    not FHasInstrument or (FPositionPendingMs <> 0) or
    not DoFindPosition(vPosition) then
    Exit;
  vDrop := sgcTraderChartBracketDrop(vPosition, aNewY, FPriceTick, FDecimals,
    DoTriggerPrice, DoSettleAsset);
  // less than one tick from the entry: nothing to do
  if vDrop.Kind = tcbNone then
    Exit;
  if vDrop.Kind = tcbTakeProfit then
  begin
    vName := 'take profit';
    vKind := 'take profit market';
  end
  else
  begin
    vName := 'stop loss';
    vKind := 'stop market';
  end;
  if not vDrop.Valid then
  begin
    DoNotify(tnkWarning, 'Bracket refused', vDrop.Reason);
    Exit;
  end;
  if not sgcTraderChartBracketAllowed(vDrop.Kind, FOrderKinds) then
  begin
    DoNotify(tnkWarning, 'Bracket refused', FSymbol + ' does not accept ' +
      vKind + ' orders.');
    Exit;
  end;
  if not sgcTraderChartBracketOrder(vPosition, vDrop.Kind, vDrop.Price, vOrder)
  then
    Exit;
  vText := FSymbol + '  ' + vDrop.Text + sLineBreak + 'Reduce only ' + vKind +
    ' ' + vOrder.Qty.ToStringScale(FQtyDecimals);
  if not DoConfirmDialog('Place a ' + vName + ' at ' + vDrop.Price.ToStringScale
    (FDecimals) + ' for the whole position?', vText) then
    Exit;
  vResult := Hub.PlaceOrder(FBrokerKey, vOrder, False);
  if vResult.Refusal = hrConfirm then
  begin
    if not DoConfirmDialog('Place the ' + vName + '?',
      vText + sLineBreak + sLineBreak + vResult.Reason) then
      Exit;
    vResult := Hub.PlaceOrder(FBrokerKey, vOrder, True);
  end;
  if not vResult.Accepted then
  begin
    DoNotify(tnkWarning, 'Bracket refused', vResult.Reason);
    Exit;
  end;
  DoStartPositionPending(False);
  Result := True;
end;

procedure TsgcTraderChartPanel.DoPositionLineClose(aIndex: Integer);
var
  vPosition: TsgcTraderPosition;
  vResult: TsgcTraderHubResult;
  vText: string;
begin
  if (aIndex < 0) or (aIndex >= FChart.Drawings.Count) or
    not sgcTraderChartIsPositionKey(FChart.Drawings[aIndex].Key) or
    (FPositionPendingMs <> 0) or not DoFindPosition(vPosition) then
    Exit;
  vText := FSymbol + '  ' + sgcTraderChartPositionText(vPosition,
    DoPositionPrice, FDecimals, FQtyDecimals, DoSettleAsset);
  if not DoConfirmDialog('Close the position?', vText) then
    Exit;
  vResult := Hub.ClosePosition(FBrokerKey, FSymbol, False);
  if vResult.Refusal = hrConfirm then
  begin
    if not DoConfirmDialog('Close the position?', vText + sLineBreak +
      sLineBreak + vResult.Reason) then
      Exit;
    vResult := Hub.ClosePosition(FBrokerKey, FSymbol, True);
  end;
  if not vResult.Accepted then
  begin
    DoNotify(tnkWarning, 'Close refused', vResult.Reason);
    Exit;
  end;
  // the line stays (locked) until the position leaves the account
  DoStartPositionPending(True);
end;

procedure TsgcTraderChartPanel.FrameTick(aNowMs: Int64);
begin
  inherited;
  FFrameMs := aNowMs;
  if Hub = nil then
    Exit;
  if not FSetupLoaded then
    DoLoadSetup;
  DoCheckFrameRate(aNowMs);
  DoCheckLink;
  if FCandleHandle = 0 then
    DoSubscribe;
  if FCandleHandle = 0 then
    Exit;
  DoCheckStatus;
  DoCheckInstrument(aNowMs);
  DoCheckHistory(aNowMs);
  DoReadCandles;
  DoReadTicker;
  DoCheckView(aNowMs);
  DoCheckAxisFit;
  DoCheckDrawings(aNowMs);
  DoCheckOrders(aNowMs);
  FIndicators.UpdateLegends(FView.Visible);
end;

function TsgcTraderChartPanel.IsLatencySensitive: Boolean;
begin
  Result := True;
end;

procedure TsgcTraderChartPanel.DoReleaseMarketData;
begin
  // off screen: the subscriptions and the bars go; the next FrameTick on
  // screen subscribes again and reloads the history behind the placeholder
  DoUnsubscribe;
  DoClearData;
end;

procedure TsgcTraderChartPanel.ApplyTheme(aTheme: TsgcUITheme);
var
  vDef: TsgcUIThemeDef;
begin
  inherited;
  vDef := sgcUIThemeDef(aTheme);
  FHost.Color := sgcUIColorToVCL(vDef.Background);
  FToolbar.Theme := aTheme;
  FChart.Theme := aTheme;
  FTheme := aTheme;
  FIndicators.ApplyTheme(aTheme);
  if FPicker <> nil then
    FPicker.ApplyTheme(aTheme);
end;

end.
