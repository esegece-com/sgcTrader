{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_OrderBook;

{$I sgcVer.inc}

interface

uses
  Winapi.Windows, System.SysUtils, System.Classes, System.Math, Vcl.Controls,
  Vcl.ExtCtrls, Vcl.StdCtrls, Vcl.Graphics,
  Vcl.Forms,
  // sgc
  sgcUICore_Canvas, sgcUICore_Theme, sgcUICore_Theme_VCL, sgcGrid_Columns,
  sgcGrid_Render, sgcGrid_VCL, sgcToolbar_Model, sgcToolbar_VCL,
  sgcCharts_Types, sgcCharts_Chart, sgcCharts_Series, sgcCharts_Axis,
  sgcCharts_Annotation,
  sgcCharts_Interaction, sgcCharts_VCL,
  sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Broker, sgcTrader_Session,
  sgcTrader_Hub, sgcTrader_UI_Panel, sgcTrader_UI_OrderBook_Logic,
  sgcTrader_UI_Main_Logic;

type
  TsgcTraderOBPricePickedEvent = procedure(Sender: TObject;
    const aPrice: TsgcTraderDecimal; aSide: TsgcTraderOBSide) of object;

  { every colour of the panel in one place (a colour blind preset only has to
    fill this record) }
  TsgcTraderOBColors = record
    Bid: TsgcUIColor;
    Ask: TsgcUIColor;
    FlashUp: TsgcUIColor;
    FlashDown: TsgcUIColor;
    BarAlpha: Byte;
    FlashAlpha: Byte;
  end;

  { Book: the price, size and total table; Depth: the cumulative depth chart;
    DOM: the price ladder with one row per grouped tick }
  TsgcTraderOBView = (obvBook, obvDepth, obvDom);

  { the order book (depth) of a symbol: asks on top, a spread row with the
    mid, the spread and the spread in bps, bids below; price, size and total
    columns with cumulative depth bars, a 250 ms flash on a size change and
    the tick grouping in the toolbar }
  TsgcTraderOrderBookPanel = class(TsgcTraderPanel)
  private
    FToolbar: TsgcVCLToolbar;
    FSymbolItem: TsgcToolbarItem;
    FGroupItems: array of TsgcToolbarItem;
    FBody: TPanel;
    FGrid: TsgcVCLGrid;
    FPlaceholder: TLabel;
    FColors: TsgcTraderOBColors;
    FOnPricePicked: TsgcTraderOBPricePickedEvent;
    // target
    FBrokerKey: string;
    FSymbol: string;
    FHandle: Integer;
    FLinkVersion: Int64;
    FOwnSymbol: Boolean;
    FActiveVersion: Int64;
    // snapshots
    FBookVersion: Int64;
    FStatusVersion: Int64;
    FBook: TsgcTraderHubBook;
    FHasBook: Boolean;
    FStatus: TsgcTraderHubStatus;
    FHasStatus: Boolean;
    FInstrumentOk: Boolean;
    FTick: TsgcTraderDecimal;
    FLot: TsgcTraderDecimal;
    FTickDecimals: Integer;
    FPriceDecimals: Integer;
    FQtyDecimals: Integer;
    // display
    FGroupIndex: Integer;
    FRowsPerSide: Integer;
    FBids: TsgcTraderOBLevels;
    FAsks: TsgcTraderOBLevels;
    FBidCount: Integer;
    FAskCount: Integer;
    FRows: TsgcTraderOBRows;
    FPrev: TsgcTraderOBRows;
    FKeys: TArray<string>;
    FSpread: array [0 .. 2] of string;
    FPrevSpread: array [0 .. 2] of string;
    FMaxCum: Int64;
    FBuilt: Boolean;
    FCaption: string;
    FPlaceholderText: string;
    // flash and painting
    FNowMs: Int64;
    FFlashStart: TArray<Int64>;
    FFlashClear: Boolean;
    FLastFrameMs: Int64;
    FFrameAsked: Boolean;
    FFlashDir: TArray<Integer>;
    FFlashing: Boolean;
    FRowLeft: Integer;
    FRowRight: Integer;
    FExtentDirty: Boolean;
    // view modes
    FView: TsgcTraderOBView;
    FViewItems: array [TsgcTraderOBView] of TsgcToolbarItem;
    FCentreItem: TsgcToolbarItem;
    FAllBids: TsgcTraderOBLevels;
    FAllAsks: TsgcTraderOBLevels;
    FAllBidCount: Integer;
    FAllAskCount: Integer;
    FTickD: Double;
    FLotD: Double;
    // depth chart
    FDepthHost: TPanel;
    FDepthReadout: TLabel;
    FReadoutText: string;
    FChart: TsgcChart;
    FBidSeries: TsgcChartSeries_Area;
    FAskSeries: TsgcChartSeries_Area;
    FMidLine: TsgcChartAnnotation;
    FDepthView: TsgcVCLChart;
    FDepthPoints: TsgcTraderOBDepthPoints;
    FDepthRangeBps: Integer;
    // DOM ladder
    FDomGrid: TsgcVCLGrid;
    FLadder: TsgcTraderOBLadderRows;
    FLadderPrev: TsgcTraderOBLadderRows;
    FLadderKeys: TArray<string>;
    FLadderTop: Int64;
    FLadderStep: Integer;
    FLadderValid: Boolean;
    FLadderBuilt: Boolean;
    FLadderMaxLots: Int64;
    FBestBidTicks: Int64;
    FBestAskTicks: Int64;
    FDomMouseOver: Boolean;
    FDomCentrePending: Boolean;
    FAccountVersion: Int64;
    FOpenOrders: TArray<TsgcTraderOrder>;
    FOwn: TsgcTraderOBOwnLevels;
    FOwnCount: Integer;
    procedure DoCreateDepth;
    procedure DoCreateDom;
    procedure DoSetView(aView: TsgcTraderOBView);
    function DoHasRows: Boolean;
    procedure DoSetVisible(aControl: TControl; aValue: Boolean);
    procedure DoApplyFormats;
    procedure DoGroupAll;
    procedure DoRefreshDepth;
    procedure DoFillSeries(aSeries: TsgcChartSeries_Area;
      const aLevels: TsgcTraderOBLevels; aCount: Integer;
      aSide: TsgcTraderOBSide; aMidTicks2: Int64);
    procedure DoRefreshDom;
    procedure DoLadderRetop;
    function DoLadderText(aRow, aCol: Integer): string;
    procedure DoApplyLadder;
    function DoDomVisibleRows: Integer;
    procedure DoDomScrollToMid;
    procedure DoDomFollow;
    procedure OnDepthCrosshair(Sender: TObject; const aHit: TsgcChartHitInfo);
    procedure OnDomCellClick(Sender: TObject; aRow, aCol: Integer);
    procedure OnDomCellStyle(Sender: TObject; aRow, aCol: Integer;
      var aBack, aFore: TsgcUIColor; var aBold: Boolean);
    procedure OnDomCustomDrawCell(Sender: TObject; aCanvas: TsgcUICanvas;
      aRow, aCol, aLeft, aTop, aRight, aBottom: Integer;
      aState: TsgcGridCellDrawStates; var aDefaultDraw: Boolean);
    procedure OnDomMouseEnter(Sender: TObject);
    procedure OnDomMouseLeave(Sender: TObject);
    procedure OnDomKeyDown(Sender: TObject; var Key: Word; Shift: TShiftState);
    procedure DoCreateControls;
    procedure DoSetColors(aDark: Boolean);
    procedure DoSetGrouping(aIndex: Integer);
    procedure DoSwitch(const aBrokerKey, aSymbol: string);
    procedure DoResolveTarget;
    procedure DoLoadInstrument;
    function DoRowsPerSide: Integer;
    function DoCellText(aRow, aCol: Integer): string;
    procedure DoSpreadTexts;
    procedure DoRefresh;
    procedure DoApplyRows;
    procedure DoShowState;
    procedure DoBookFrame;
    procedure DoTickFlash(aFrame: Boolean);
    procedure DoFill(aCanvas: TsgcUICanvas;
      aLeft, aTop, aRight, aBottom: Integer; aColor: TsgcUIColor);
    procedure OnToolbarItemClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnGridCellClick(Sender: TObject; aRow, aCol: Integer);
    procedure OnGridCellStyle(Sender: TObject; aRow, aCol: Integer;
      var aBack, aFore: TsgcUIColor; var aBold: Boolean);
    procedure OnGridCustomDrawCell(Sender: TObject; aCanvas: TsgcUICanvas;
      aRow, aCol, aLeft, aTop, aRight, aBottom: Integer;
      aState: TsgcGridCellDrawStates; var aDefaultDraw: Boolean);
  public
    constructor Create(aOwner: TComponent); override;
    destructor Destroy; override;
    procedure FrameTick(aNowMs: Int64); override;
    function IsLatencySensitive: Boolean; override;
    procedure DoReleaseMarketData; override;
    procedure DoAcquireMarketData; override;
    procedure ApplyTheme(aTheme: TsgcUITheme); override;
    property BrokerKey: string read FBrokerKey;
    property Symbol: string read FSymbol;
    property View: TsgcTraderOBView read FView write DoSetView;
    { the depth chart keeps the levels inside this many basis points around
      the mid (0 = every level) }
    property DepthRangeBps: Integer read FDepthRangeBps write FDepthRangeBps;
    { re centres the DOM ladder on the mid (the centre button, Home) }
    procedure CentreLadder;
    { a click on an ask or bid row (Book) or on the bid or ask column (DOM):
      the price of the row (the bucket price when grouped) and its side }
    property OnPricePicked: TsgcTraderOBPricePickedEvent read FOnPricePicked
      write FOnPricePicked;
  end;

implementation

{$R *.dfm}

const
  CS_OB_FLASH_MS = 250;
  // a flash that ended waits this long for the paint of a new book version
  // before one paint of its own clears it
  CS_OB_FLASH_HOLD_MS = 100;
  CS_OB_ROW_HEIGHT = 20;
  CS_OB_HEADER_HEIGHT = 24;
  CS_OB_FIELDS: array [0 .. 2] of string = ('price', 'size', 'total');
  CS_OB_VIEW_CAPTIONS: array [TsgcTraderOBView] of string = ('Book',
    'Depth', 'DOM');
  CS_OB_VIEW_HINTS: array [TsgcTraderOBView] of string = ('Price levels',
    'Cumulative depth chart', 'Price ladder with your open orders');
  CS_OB_LADDER_FIELDS: array [0 .. 3] of string = ('bid', 'price',
    'ask', 'own');
  { 1001 rows: 500 grouped ticks above and below the centre }
  CS_OB_LADDER_ROWS = 1001;
  { the ladder is re centred on the mid when it gets this close to an end }
  CS_OB_LADDER_MARGIN = 50;
  CS_OB_DEPTH_RANGE_BPS = 200;
  CS_OB_DEPTH_CAPACITY = 2 * CS_SGCTRADER_HUB_BOOK_DEPTH + 8;
  CS_OB_HIGHLIGHT_ALPHA = $30;
  CS_OB_OWN_ALPHA = $50;

constructor TsgcTraderOrderBookPanel.Create(aOwner: TComponent);
begin
  inherited Create(aOwner);
  FActiveVersion := -1;
  Title := 'Order book';
  FGroupIndex := CS_SGCTRADER_OB_GROUPING_DEFAULT;
  FView := obvBook;
  FDepthRangeBps := CS_OB_DEPTH_RANGE_BPS;
  DoSetColors(True);
  DoCreateControls;
end;

procedure TsgcTraderOrderBookPanel.CentreLadder;
begin
  FLadderValid := False;
  if FInstrumentOk and FHasBook and (FView = obvDom) then
  begin
    DoRefreshDom;
    DoDomScrollToMid;
  end
  else
    FDomCentrePending := True;
end;

destructor TsgcTraderOrderBookPanel.Destroy;
begin
  if (Hub <> nil) and (FHandle > 0) then
    Hub.Unsubscribe(FHandle);
  FHandle := 0;
  inherited;
end;

procedure TsgcTraderOrderBookPanel.DoCreateControls;
var
  i: Integer;
  v: TsgcTraderOBView;
  oItem: TsgcToolbarItem;
  oColumn: TsgcGridColumn;
begin
  FToolbar := TsgcVCLToolbar.Create(Self);
  FToolbar.Parent := Self;
  FToolbar.Align := alTop;
  FToolbar.ShowCaptions := True;
  FToolbar.OnItemClick := OnToolbarItemClick;
  FSymbolItem := FToolbar.Items.Add;
  FSymbolItem.Kind := tikLabel;
  FSymbolItem.Caption := '';
  oItem := FToolbar.Items.Add;
  oItem.Kind := tikSpacer;
  for v := Low(TsgcTraderOBView) to High(TsgcTraderOBView) do
  begin
    oItem := FToolbar.Items.Add;
    oItem.Kind := tikToggle;
    oItem.GroupIndex := 2;
    oItem.Caption := CS_OB_VIEW_CAPTIONS[v];
    oItem.Hint := CS_OB_VIEW_HINTS[v];
    oItem.Down := v = FView;
    FViewItems[v] := oItem;
  end;
  oItem := FToolbar.Items.Add;
  oItem.Kind := tikSeparator;
  SetLength(FGroupItems, Length(CS_SGCTRADER_OB_GROUPINGS));
  for i := 0 to High(FGroupItems) do
  begin
    oItem := FToolbar.Items.Add;
    oItem.Kind := tikToggle;
    oItem.GroupIndex := 1;
    oItem.Caption := sgcTraderOBGroupingCaption(i);
    oItem.Hint := 'Group the price levels by ' + oItem.Caption + ' the tick';
    oItem.Down := i = FGroupIndex;
    FGroupItems[i] := oItem;
  end;
  FCentreItem := FToolbar.Items.Add;
  FCentreItem.Kind := tikButton;
  FCentreItem.Caption := 'Centre';
  FCentreItem.Hint := 'Centre the ladder on the mid (Home)';
  FCentreItem.Visible := False;

  FBody := TPanel.Create(Self);
  FBody.Parent := Self;
  FBody.Align := alClient;
  FBody.BevelOuter := bvNone;
  FBody.ParentBackground := False;
  FBody.Caption := '';

  FGrid := TsgcVCLGrid.Create(Self);
  FGrid.Parent := FBody;
  FGrid.Align := alClient;
  FGrid.ReadOnly := True;
  FGrid.FlashChanges := False;
  FGrid.GridLinesH := False;
  FGrid.GridLinesV := False;
  FGrid.AlternateRows := False;
  FGrid.AutoFitColumns := True;
  FGrid.RowHeight := CS_OB_ROW_HEIGHT;
  FGrid.HeaderHeight := CS_OB_HEADER_HEIGHT;
  oColumn := FGrid.Columns.Add(CS_OB_FIELDS[0], 'Price', gdtText);
  oColumn.Alignment := gaRight;
  oColumn := FGrid.Columns.Add(CS_OB_FIELDS[1], 'Size', gdtText);
  oColumn.Alignment := gaRight;
  oColumn := FGrid.Columns.Add(CS_OB_FIELDS[2], 'Total', gdtText);
  oColumn.Alignment := gaRight;
  FGrid.OnCellClick := OnGridCellClick;
  FGrid.OnGetCellStyle := OnGridCellStyle;
  FGrid.OnCustomDrawCell := OnGridCustomDrawCell;
  FGrid.Visible := False;
  DoCreateDepth;
  DoCreateDom;

  FPlaceholderText := 'No data';
  FPlaceholder := DoNewPlaceholder(FBody, FPlaceholderText);
end;

procedure TsgcTraderOrderBookPanel.DoCreateDepth;
var
  oAxis: TsgcChartAxis;

  function DoNewSeries(const aTitle: string; aColor: TsgcUIColor)
    : TsgcChartSeries_Area;
  begin
    Result := TsgcChartSeries_Area.Create(Self);
    Result.Title := aTitle;
    Result.Capacity := CS_OB_DEPTH_CAPACITY;
    Result.Color := aColor;
    Result.LineWidth := 1.5;
    Result.FillOpacity := 0.25;
    Result.Baseline := 0;
    Result.AxisX := 'X';
    Result.AxisY := 'Y';
    Result.Chart := FChart;
  end;

begin
  FDepthHost := TPanel.Create(Self);
  FDepthHost.Parent := FBody;
  FDepthHost.Align := alClient;
  FDepthHost.BevelOuter := bvNone;
  FDepthHost.ParentBackground := False;
  FDepthHost.ShowCaption := False;
  FDepthHost.Visible := False;
  FDepthReadout := TLabel.Create(Self);
  FDepthReadout.Parent := FDepthHost;
  FDepthReadout.Align := alTop;
  FDepthReadout.AutoSize := False;
  FDepthReadout.Height := 18;
  FDepthReadout.AlignWithMargins := True;
  FDepthReadout.Margins.Left := 6;
  FDepthReadout.Margins.Top := 2;
  FDepthReadout.Margins.Bottom := 0;
  if Screen.Fonts.IndexOf('Cascadia Mono') >= 0 then
    FDepthReadout.Font.Name := 'Cascadia Mono'
  else
    FDepthReadout.Font.Name := 'Consolas';
  FDepthReadout.Font.Size := 9;
  FReadoutText := 'Point at the chart: price / cum size';
  FDepthReadout.Caption := FReadoutText;
  // the model
  FChart := TsgcChart.Create(Self);
  FChart.Title.Visible := False;
  FChart.Subtitle.Visible := False;
  FChart.Legend.Visible := False;
  FChart.Margins.Left := 4;
  FChart.Margins.Top := 4;
  FChart.Margins.Right := 4;
  FChart.Margins.Bottom := 4;
  FChart.FormatSettings := TFormatSettings.Invariant;
  FChart.Interaction.ZoomMode := czmNone;
  FChart.Interaction.Crosshair := True;
  FChart.Interaction.Tooltip := False;
  FChart.Interaction.SnapToPoint := True;
  FChart.Interaction.BoxZoom := False;
  FChart.Interaction.WheelZoom := False;
  FChart.Interaction.Pan := False;
  FChart.OnCrosshairMove := OnDepthCrosshair;
  oAxis := FChart.Axes.Find('X');
  if oAxis <> nil then
    oAxis.GridVisible := False;
  oAxis := FChart.Axes.Find('Y');
  if oAxis <> nil then
    oAxis.Position := capRight;
  FBidSeries := DoNewSeries('Bids', FColors.Bid);
  FAskSeries := DoNewSeries('Asks', FColors.Ask);
  FMidLine := FChart.Annotations.Add;
  FMidLine.Kind := cakVerticalLine;
  FMidLine.AxisX := 'X';
  FMidLine.AxisY := 'Y';
  FMidLine.Dash := cadDash;
  FMidLine.LineWidth := 1;
  FMidLine.Visible := False;
  // the view
  FDepthView := TsgcVCLChart.Create(Self);
  FDepthView.Parent := FDepthHost;
  FDepthView.Align := alClient;
  FDepthView.Chart := FChart;
end;

procedure TsgcTraderOrderBookPanel.DoCreateDom;
var
  oColumn: TsgcGridColumn;
begin
  FDomGrid := TsgcVCLGrid.Create(Self);
  FDomGrid.Parent := FBody;
  FDomGrid.Align := alClient;
  FDomGrid.ReadOnly := True;
  FDomGrid.FlashChanges := False;
  FDomGrid.GridLinesH := False;
  FDomGrid.GridLinesV := True;
  FDomGrid.AlternateRows := False;
  FDomGrid.AutoFitColumns := True;
  FDomGrid.RowHeight := CS_OB_ROW_HEIGHT;
  FDomGrid.HeaderHeight := CS_OB_HEADER_HEIGHT;
  oColumn := FDomGrid.Columns.Add(CS_OB_LADDER_FIELDS[0], 'Bid', gdtText);
  oColumn.Alignment := gaRight;
  oColumn := FDomGrid.Columns.Add(CS_OB_LADDER_FIELDS[1], 'Price', gdtText);
  oColumn.Alignment := gaCenter;
  // auto fit shares the width by these weights: room for a bold 1x price
  oColumn.Width := 130;
  oColumn := FDomGrid.Columns.Add(CS_OB_LADDER_FIELDS[2], 'Ask', gdtText);
  oColumn.Alignment := gaLeft;
  oColumn := FDomGrid.Columns.Add(CS_OB_LADDER_FIELDS[3], 'Own', gdtText);
  oColumn.Alignment := gaCenter;
  oColumn.Width := 80;
  FDomGrid.OnCellClick := OnDomCellClick;
  FDomGrid.OnGetCellStyle := OnDomCellStyle;
  FDomGrid.OnCustomDrawCell := OnDomCustomDrawCell;
  FDomGrid.OnMouseEnter := OnDomMouseEnter;
  FDomGrid.OnMouseLeave := OnDomMouseLeave;
  FDomGrid.OnKeyDown := OnDomKeyDown;
  FDomGrid.Visible := False;
end;

procedure TsgcTraderOrderBookPanel.DoSetVisible(aControl: TControl;
  aValue: Boolean);
begin
  if aControl.Visible <> aValue then
    aControl.Visible := aValue;
end;

function TsgcTraderOrderBookPanel.DoHasRows: Boolean;
begin
  if FView = obvBook then
    Result := FBidCount + FAskCount > 0
  else
    Result := FAllBidCount + FAllAskCount > 0;
end;

procedure TsgcTraderOrderBookPanel.DoSetView(aView: TsgcTraderOBView);
var
  v: TsgcTraderOBView;
begin
  for v := Low(TsgcTraderOBView) to High(TsgcTraderOBView) do
    FViewItems[v].Down := v = aView;
  FCentreItem.Visible := aView = obvDom;
  if aView = FView then
    Exit;
  FView := aView;
  FBuilt := False;
  FDomMouseOver := False;
  FDomCentrePending := True;
  if FInstrumentOk and FHasBook then
    DoRefresh;
  DoShowState;
end;

procedure TsgcTraderOrderBookPanel.DoApplyFormats;
var
  oAxis: TsgcChartAxis;
begin
  if not FInstrumentOk then
    Exit;
  oAxis := FChart.Axes.Find('X');
  if oAxis <> nil then
    oAxis.LabelFormat := sgcTraderOBNumberMask(FPriceDecimals);
  oAxis := FChart.Axes.Find('Y');
  if oAxis <> nil then
    oAxis.LabelFormat := sgcTraderOBNumberMask(FQtyDecimals);
end;

procedure TsgcTraderOrderBookPanel.DoGroupAll;
var
  vFactor: Integer;
begin
  vFactor := CS_SGCTRADER_OB_GROUPINGS[FGroupIndex];
  FAllBidCount := sgcTraderOBGroupLevels(FBook.Bids, obsBid, vFactor,
    CS_SGCTRADER_HUB_BOOK_DEPTH, FAllBids);
  FAllAskCount := sgcTraderOBGroupLevels(FBook.Asks, obsAsk, vFactor,
    CS_SGCTRADER_HUB_BOOK_DEPTH, FAllAsks);
end;

procedure TsgcTraderOrderBookPanel.DoFillSeries(aSeries: TsgcChartSeries_Area;
  const aLevels: TsgcTraderOBLevels; aCount: Integer; aSide: TsgcTraderOBSide;
  aMidTicks2: Int64);
var
  i, vCount: Integer;
begin
  vCount := sgcTraderOBDepthPoints(aLevels, aCount, aSide, aMidTicks2,
    FDepthRangeBps, FDepthPoints);
  aSeries.Clear;
  for i := 0 to vCount - 1 do
    aSeries.AddXY(FDepthPoints[i].PriceTicks * FTickD,
      FDepthPoints[i].CumLots * FLotD);
end;

procedure TsgcTraderOrderBookPanel.DoRefreshDepth;
var
  vInfo: TsgcTraderOBSpreadInfo;
begin
  DoGroupAll;
  vInfo.Valid := False;
  if (FAllBidCount > 0) and (FAllAskCount > 0) then
    vInfo := sgcTraderOBSpread(FBook.Bids[0].PriceTicks,
      FBook.Asks[0].PriceTicks);
  FChart.BeginUpdate;
  try
    if vInfo.Valid then
    begin
      DoFillSeries(FBidSeries, FAllBids, FAllBidCount, obsBid, vInfo.MidTicks2);
      DoFillSeries(FAskSeries, FAllAsks, FAllAskCount, obsAsk, vInfo.MidTicks2);
      FMidLine.X1 := vInfo.MidTicks2 * FTickD / 2;
      FMidLine.X2 := FMidLine.X1;
      FMidLine.Visible := True;
    end
    else
    begin
      FBidSeries.Clear;
      FAskSeries.Clear;
      FMidLine.Visible := False;
    end;
  finally
    FChart.EndUpdate;
  end;
end;

procedure TsgcTraderOrderBookPanel.DoLadderRetop;
var
  vMid: Int64;
begin
  vMid := (FBook.Bids[0].PriceTicks + FBook.Asks[0].PriceTicks) div 2;
  FLadderStep := CS_SGCTRADER_OB_GROUPINGS[FGroupIndex];
  FLadderTop := sgcTraderOBLadderTop(vMid, FLadderStep, CS_OB_LADDER_ROWS);
  FLadderValid := True;
  FDomCentrePending := True;
end;

procedure TsgcTraderOrderBookPanel.DoRefreshDom;
var
  vFactor, vRow: Integer;
begin
  DoGroupAll;
  vFactor := CS_SGCTRADER_OB_GROUPINGS[FGroupIndex];
  FOwnCount := sgcTraderOBOwnOrders(FOpenOrders, FSymbol, FTick, FLot,
    vFactor, FOwn);
  if (FAllBidCount = 0) or (FAllAskCount = 0) or (Length(FBook.Bids) = 0) or
    (Length(FBook.Asks) = 0) then
    Exit;
  FBestBidTicks := FAllBids[0].PriceTicks;
  FBestAskTicks := FAllAsks[0].PriceTicks;
  if (not FLadderValid) or (FLadderStep <> vFactor) then
    DoLadderRetop
  else if not FDomMouseOver then
  begin
    // the market walked close to an end of the ladder: centre it again
    vRow := sgcTraderOBLadderRow(FLadderTop, FLadderStep, CS_OB_LADDER_ROWS,
      FBestBidTicks);
    if (vRow < CS_OB_LADDER_MARGIN) or
      (vRow > CS_OB_LADDER_ROWS - 1 - CS_OB_LADDER_MARGIN) then
      DoLadderRetop;
  end;
  sgcTraderOBLadderFill(FAllBids, FAllBidCount, FAllAsks, FAllAskCount, FOwn,
    FOwnCount, FLadderTop, FLadderStep, CS_OB_LADDER_ROWS, FLadder);
  DoApplyLadder;
end;

function TsgcTraderOrderBookPanel.DoLadderText(aRow, aCol: Integer): string;
var
  vBuy, vSell: Int64;
begin
  Result := '';
  if (aRow < 0) or (aRow > High(FLadder)) then
    Exit;
  case aCol of
    0:
      if FLadder[aRow].BidLots > 0 then
        Result := sgcTraderOBFormatTicks(FLadder[aRow].BidLots, FLot,
          FQtyDecimals);
    1:
      Result := sgcTraderOBFormatTicks(FLadder[aRow].PriceTicks, FTick,
        FPriceDecimals);
    2:
      if FLadder[aRow].AskLots > 0 then
        Result := sgcTraderOBFormatTicks(FLadder[aRow].AskLots, FLot,
          FQtyDecimals);
    3:
      begin
        vBuy := FLadder[aRow].OwnBuyLots;
        vSell := FLadder[aRow].OwnSellLots;
        if (vBuy > 0) and (vSell > 0) then
          Result := 'B ' + sgcTraderOBFormatTicks(vBuy, FLot, FQtyDecimals) +
            ' / S ' + sgcTraderOBFormatTicks(vSell, FLot, FQtyDecimals)
        else if vBuy > 0 then
          Result := sgcTraderOBFormatTicks(vBuy, FLot, FQtyDecimals)
        else if vSell > 0 then
          Result := sgcTraderOBFormatTicks(vSell, FLot, FQtyDecimals);
      end;
  end;
end;

procedure TsgcTraderOrderBookPanel.DoApplyLadder;
var
  i, vCol: Integer;
  vMax: Int64;
  vRepaint, vChanged: Boolean;
begin
  vMax := 0;
  for i := 0 to High(FLadder) do
  begin
    if FLadder[i].BidLots > vMax then
      vMax := FLadder[i].BidLots;
    if FLadder[i].AskLots > vMax then
      vMax := FLadder[i].AskLots;
  end;
  vRepaint := vMax <> FLadderMaxLots;
  FLadderMaxLots := vMax;
  if (not FLadderBuilt) or (Length(FLadderPrev) <> Length(FLadder)) then
  begin
    if Length(FLadderKeys) <> Length(FLadder) then
    begin
      SetLength(FLadderKeys, Length(FLadder));
      for i := 0 to High(FLadderKeys) do
        FLadderKeys[i] := 'd' + IntToStr(i);
    end;
    FDomGrid.Data.BeginUpdate;
    try
      FDomGrid.Data.Clear;
      for i := 0 to High(FLadder) do
        FDomGrid.Data.AppendRow(FLadderKeys[i],
          [DoLadderText(i, 0), DoLadderText(i, 1), DoLadderText(i, 2),
          DoLadderText(i, 3)]);
    finally
      FDomGrid.Data.EndUpdate;
    end;
    FLadderPrev := Copy(FLadder);
    FLadderBuilt := True;
    FDomGrid.ContentChanged;
    Exit;
  end;
  FDomGrid.Data.BeginUpdate;
  try
    for i := 0 to High(FLadder) do
    begin
      vChanged := False;
      if FLadder[i].PriceTicks <> FLadderPrev[i].PriceTicks then
      begin
        // a new top: every column of the row moves
        for vCol := 0 to 3 do
          FDomGrid.Data.UpdateCell(FLadderKeys[i], CS_OB_LADDER_FIELDS[vCol],
            DoLadderText(i, vCol));
        vChanged := True;
      end
      else
      begin
        if FLadder[i].BidLots <> FLadderPrev[i].BidLots then
        begin
          FDomGrid.Data.UpdateCell(FLadderKeys[i], CS_OB_LADDER_FIELDS[0],
            DoLadderText(i, 0));
          vChanged := True;
        end;
        if FLadder[i].AskLots <> FLadderPrev[i].AskLots then
        begin
          FDomGrid.Data.UpdateCell(FLadderKeys[i], CS_OB_LADDER_FIELDS[2],
            DoLadderText(i, 2));
          vChanged := True;
        end;
        if (FLadder[i].OwnBuyLots <> FLadderPrev[i].OwnBuyLots) or
          (FLadder[i].OwnSellLots <> FLadderPrev[i].OwnSellLots) then
        begin
          FDomGrid.Data.UpdateCell(FLadderKeys[i], CS_OB_LADDER_FIELDS[3],
            DoLadderText(i, 3));
          vChanged := True;
        end;
      end;
      if vChanged then
        FLadderPrev[i] := FLadder[i];
    end;
  finally
    FDomGrid.Data.EndUpdate;
  end;
  if vRepaint then
    FDomGrid.ContentChanged;
end;

function TsgcTraderOrderBookPanel.DoDomVisibleRows: Integer;
var
  vPPI: Integer;
begin
  vPPI := FDomGrid.CurrentPPI;
  if vPPI <= 0 then
    vPPI := 96;
  Result := (FDomGrid.ClientHeight - MulDiv(CS_OB_HEADER_HEIGHT, vPPI, 96))
    div Max(1, MulDiv(CS_OB_ROW_HEIGHT, vPPI, 96));
  if Result < 1 then
    Result := 1;
end;

procedure TsgcTraderOrderBookPanel.DoDomScrollToMid;
var
  vBid, vAsk: Integer;
begin
  FDomCentrePending := False;
  if not FLadderBuilt then
    Exit;
  vBid := sgcTraderOBLadderRow(FLadderTop, FLadderStep, CS_OB_LADDER_ROWS,
    FBestBidTicks);
  vAsk := sgcTraderOBLadderRow(FLadderTop, FLadderStep, CS_OB_LADDER_ROWS,
    FBestAskTicks);
  if (vBid < 0) or (vAsk < 0) then
    Exit;
  FDomGrid.TopRow := sgcTraderOBLadderCentreRow(vBid, vAsk, DoDomVisibleRows);
end;

procedure TsgcTraderOrderBookPanel.DoDomFollow;
var
  vBid, vAsk: Integer;
begin
  if (FView <> obvDom) or not FLadderBuilt or not FDomGrid.Visible or FDomMouseOver
  then
    Exit;
  if FDomCentrePending then
  begin
    DoDomScrollToMid;
    Exit;
  end;
  vBid := sgcTraderOBLadderRow(FLadderTop, FLadderStep, CS_OB_LADDER_ROWS,
    FBestBidTicks);
  vAsk := sgcTraderOBLadderRow(FLadderTop, FLadderStep, CS_OB_LADDER_ROWS,
    FBestAskTicks);
  // keep the inside market in the middle: centre again as soon as one side
  // has fewer than a quarter of the visible rows, not only when it left
  if (vBid >= 0) and (vAsk >= 0) and sgcTraderOBLadderNeedsCentre(vBid, vAsk,
    FDomGrid.TopRow, DoDomVisibleRows) then
    DoDomScrollToMid;
end;

procedure TsgcTraderOrderBookPanel.DoSetColors(aDark: Boolean);
begin
  if aDark then
  begin
    FColors.Bid := $FF2EBD85;
    FColors.Ask := $FFF6465D;
  end
  else
  begin
    FColors.Bid := $FF0B8A5C;
    FColors.Ask := $FFD9304E;
  end;
  FColors.FlashUp := FColors.Bid;
  FColors.FlashDown := FColors.Ask;
  FColors.BarAlpha := $38;
  FColors.FlashAlpha := $70;
end;

procedure TsgcTraderOrderBookPanel.DoSetGrouping(aIndex: Integer);
var
  i: Integer;
begin
  if (aIndex < 0) or (aIndex > High(FGroupItems)) then
    Exit;
  FGroupIndex := aIndex;
  for i := 0 to High(FGroupItems) do
    FGroupItems[i].Down := i = aIndex;
  if FInstrumentOk then
    FPriceDecimals := sgcTraderOBStepDecimals(FTick,
      CS_SGCTRADER_OB_GROUPINGS[FGroupIndex]);
  FBuilt := False;
  FLadderValid := False;
  DoApplyFormats;
  if FInstrumentOk and FHasBook then
  begin
    DoRefresh;
    DoShowState;
  end;
end;

procedure TsgcTraderOrderBookPanel.DoSwitch(const aBrokerKey, aSymbol: string);
begin
  if (Hub <> nil) and (FHandle > 0) then
    Hub.Unsubscribe(FHandle);
  FHandle := 0;
  FBrokerKey := aBrokerKey;
  FSymbol := aSymbol;
  FBookVersion := 0;
  FStatusVersion := 0;
  FHasBook := False;
  FHasStatus := False;
  FInstrumentOk := False;
  FBuilt := False;
  FBidCount := 0;
  FAskCount := 0;
  FAllBidCount := 0;
  FAllAskCount := 0;
  FLadderValid := False;
  FLadderBuilt := False;
  FDomCentrePending := True;
  FAccountVersion := 0;
  FOpenOrders := nil;
  FOwnCount := 0;
  FBidSeries.Clear;
  FAskSeries.Clear;
  FMidLine.Visible := False;
  if (Hub <> nil) and (aBrokerKey <> '') and (aSymbol <> '') then
    FHandle := Hub.Subscribe(aBrokerKey, aSymbol, stBook);
  DoShowState;
end;

procedure TsgcTraderOrderBookPanel.DoResolveTarget;
var
  vLink: TsgcTraderHubLink;
  vKey, vSymbol: string;
begin
  if LinkColor <> tlcNone then
  begin
    vLink := Hub.GetLink(LinkColor);
    if vLink.Version <> FLinkVersion then
    begin
      FLinkVersion := vLink.Version;
      if (vLink.BrokerKey <> '') and (vLink.Symbol <> '') then
      begin
        FOwnSymbol := True;
        if (vLink.BrokerKey <> FBrokerKey) or (vLink.Symbol <> FSymbol) then
          DoSwitch(vLink.BrokerKey, vLink.Symbol);
      end;
    end;
  end;
  // no symbol from the link: the active broker and its default symbol, again
  // when the active broker changes
  if not FOwnSymbol and (Hub.ActiveBrokerVersion <> FActiveVersion) and
    sgcTraderPanelDefaultSource(Hub, vKey, vSymbol) then
  begin
    FActiveVersion := Hub.ActiveBrokerVersion;
    if (vKey <> FBrokerKey) or (vSymbol <> FSymbol) then
      DoSwitch(vKey, vSymbol);
  end;
end;

procedure TsgcTraderOrderBookPanel.DoLoadInstrument;
var
  vInstrument: TsgcTraderInstrument;
begin
  if not Hub.TryGetInstrument(FBrokerKey, FSymbol, vInstrument) then
    Exit;
  if (vInstrument.PriceTick.Sign <= 0) or (vInstrument.LotStep.Sign <= 0) then
    Exit;
  FTick := vInstrument.PriceTick;
  FLot := vInstrument.LotStep;
  FTickDecimals := sgcTraderOBStepDecimals(FTick, 1);
  FPriceDecimals := sgcTraderOBStepDecimals(FTick,
    CS_SGCTRADER_OB_GROUPINGS[FGroupIndex]);
  FQtyDecimals := sgcTraderOBStepDecimals(FLot, 1);
  FTickD := FTick.ToDouble;
  FLotD := FLot.ToDouble;
  FInstrumentOk := True;
  FBuilt := False;
  DoApplyFormats;
end;

function TsgcTraderOrderBookPanel.DoRowsPerSide: Integer;
var
  vPPI, vAvail: Integer;
begin
  vPPI := FBody.CurrentPPI;
  if vPPI <= 0 then
    vPPI := 96;
  vAvail := FBody.ClientHeight - MulDiv(CS_OB_HEADER_HEIGHT, vPPI, 96);
  Result := sgcTraderOBRowsPerSide(vAvail, MulDiv(CS_OB_ROW_HEIGHT, vPPI, 96),
    CS_SGCTRADER_HUB_BOOK_DEPTH);
end;

function TsgcTraderOrderBookPanel.DoCellText(aRow, aCol: Integer): string;
begin
  Result := '';
  if (aRow < 0) or (aRow > High(FRows)) then
    Exit;
  case FRows[aRow].Kind of
    obrSpread:
      Result := FSpread[aCol];
    obrAsk, obrBid:
      case aCol of
        0:
          Result := sgcTraderOBFormatTicks(FRows[aRow].PriceTicks, FTick,
            FPriceDecimals);
        1:
          Result := sgcTraderOBFormatTicks(FRows[aRow].QtyLots, FLot,
            FQtyDecimals);
        2:
          Result := sgcTraderOBFormatTicks(FRows[aRow].CumLots, FLot,
            FQtyDecimals);
      end;
  end;
end;

procedure TsgcTraderOrderBookPanel.DoSpreadTexts;
var
  vInfo: TsgcTraderOBSpreadInfo;
begin
  FSpread[0] := '';
  FSpread[1] := '';
  FSpread[2] := '';
  if (Length(FBook.Bids) = 0) or (Length(FBook.Asks) = 0) then
    Exit;
  vInfo := sgcTraderOBSpread(FBook.Bids[0].PriceTicks,
    FBook.Asks[0].PriceTicks);
  if not vInfo.Valid then
    Exit;
  FSpread[0] := sgcTraderOBFormatMid(vInfo.MidTicks2, FTick, FTickDecimals);
  FSpread[1] := sgcTraderOBFormatTicks(vInfo.SpreadTicks, FTick, FTickDecimals);
  FSpread[2] := vInfo.Bps.ToStringScale(2) + ' bps';
end;

procedure TsgcTraderOrderBookPanel.DoRefresh;
var
  vFactor: Integer;
begin
  case FView of
    obvDepth:
      begin
        DoRefreshDepth;
        Exit;
      end;
    obvDom:
      begin
        DoRefreshDom;
        Exit;
      end;
  end;
  vFactor := CS_SGCTRADER_OB_GROUPINGS[FGroupIndex];
  FBidCount := sgcTraderOBGroupLevels(FBook.Bids, obsBid, vFactor,
    FRowsPerSide, FBids);
  FAskCount := sgcTraderOBGroupLevels(FBook.Asks, obsAsk, vFactor,
    FRowsPerSide, FAsks);
  sgcTraderOBAssignRows(FBids, FAsks, FBidCount, FAskCount,
    FRowsPerSide, FRows);
  DoSpreadTexts;
  DoApplyRows;
end;

procedure TsgcTraderOrderBookPanel.DoApplyRows;
var
  i, vCol, vDir, vWidth: Integer;
  vMaxCum, vOldMax: Int64;
  vCells: TsgcTraderOBCellSet;
  vVisible, vForce: Boolean;
begin
  vMaxCum := 0;
  if FBidCount > 0 then
    vMaxCum := FBids[FBidCount - 1].CumLots;
  if (FAskCount > 0) and (FAsks[FAskCount - 1].CumLots > vMaxCum) then
    vMaxCum := FAsks[FAskCount - 1].CumLots;
  vOldMax := FMaxCum;
  FMaxCum := vMaxCum;
  if (not FBuilt) or (Length(FPrev) <> Length(FRows)) then
  begin
    SetLength(FKeys, Length(FRows));
    for i := 0 to High(FKeys) do
      FKeys[i] := 'r' + IntToStr(i);
    FGrid.Data.BeginUpdate;
    try
      FGrid.Data.Clear;
      for i := 0 to High(FRows) do
        FGrid.Data.AppendRow(FKeys[i], [DoCellText(i, 0), DoCellText(i, 1),
          DoCellText(i, 2)]);
    finally
      FGrid.Data.EndUpdate;
    end;
    FPrev := Copy(FRows);
    for vCol := 0 to 2 do
      FPrevSpread[vCol] := FSpread[vCol];
    FFlashStart := nil;
    FFlashDir := nil;
    SetLength(FFlashStart, Length(FRows));
    SetLength(FFlashDir, Length(FRows));
    FFlashing := False;
    FBuilt := True;
    DoBookFrame;
    Exit;
  end;
  // only the cells whose text changed are written, and a frame is asked for
  // only when a row shows something new (a text, the side colour or the bar
  // pixels): a version that changes nothing visible renders nothing
  vWidth := FRowRight - FRowLeft;
  vVisible := False;
  FGrid.Data.BeginUpdate;
  try
    for i := 0 to High(FRows) do
    begin
      if FRows[i].Kind = obrSpread then
      begin
        // the spread texts are compared as shown
        vForce := FPrev[i].Kind <> obrSpread;
        for vCol := 0 to 2 do
        begin
          if vForce or (FPrevSpread[vCol] <> FSpread[vCol]) then
          begin
            FPrevSpread[vCol] := FSpread[vCol];
            FGrid.Data.UpdateCell(FKeys[i], CS_OB_FIELDS[vCol], FSpread[vCol]);
            vVisible := True;
          end;
        end;
        FPrev[i] := FRows[i];
        Continue;
      end;
      if sgcTraderOBRowDiff(FPrev[i], FRows[i], sgcTraderOBBarWidth(FPrev[i],
        vOldMax, vWidth), sgcTraderOBBarWidth(FRows[i], vMaxCum, vWidth), vCells)
      then
        vVisible := True;
      for vCol := 0 to 2 do
        if vCol in vCells then
          FGrid.Data.UpdateCell(FKeys[i], CS_OB_FIELDS[vCol],
            DoCellText(i, vCol));
      vDir := sgcTraderOBSizeDirection(FPrev[i], FRows[i]);
      if vDir <> 0 then
      begin
        FFlashStart[i] := FNowMs;
        FFlashDir[i] := vDir;
        FFlashing := True;
      end;
      FPrev[i] := FRows[i];
    end;
  finally
    FGrid.Data.EndUpdate;
  end;
  if vVisible then
    DoBookFrame;
end;

procedure TsgcTraderOrderBookPanel.DoShowState;
var
  vCaption, vText: string;
  vShow: Boolean;
begin
  vCaption := FSymbol;
  if FHasStatus and (FStatus.State <> tssLive) then
    vCaption := vCaption + '  (not live)';
  if vCaption <> FCaption then
  begin
    FCaption := vCaption;
    FSymbolItem.Caption := vCaption;
  end;
  vShow := False;
  if FHandle = 0 then
    vText := 'No symbol'
  else if FHasStatus and not FStatus.MarketDataLive then
  begin
    vText := 'Market data not live';
    if FStatus.BlockReason <> '' then
      vText := vText + sLineBreak + FStatus.BlockReason;
  end
  else if not(FInstrumentOk and FHasBook and DoHasRows) then
    vText := 'No data'
  else
  begin
    vText := FPlaceholderText;
    vShow := True;
  end;
  if vText <> FPlaceholderText then
  begin
    FPlaceholderText := vText;
    FPlaceholder.Caption := vText;
  end;
  DoSetVisible(FGrid, vShow and (FView = obvBook));
  DoSetVisible(FDepthHost, vShow and (FView = obvDepth));
  DoSetVisible(FDomGrid, vShow and (FView = obvDom));
  if FPlaceholder.Visible = vShow then
    FPlaceholder.Visible := not vShow;
end;

procedure TsgcTraderOrderBookPanel.DoBookFrame;
begin
  // the grid renders its whole client per frame and Invalidate alone blits
  // the last frame again: ContentChanged renders a new one in the next frame
  FFrameAsked := True;
  FLastFrameMs := FNowMs;
  FGrid.ContentChanged;
end;

procedure TsgcTraderOrderBookPanel.DoTickFlash(aFrame: Boolean);
var
  i: Integer;
  vAny: Boolean;
begin
  // the fade is drawn by the frames of new book versions, never by a frame
  // per tick; a flash that ended rides on the frame this tick asked for, or
  // gets one frame of its own when none was asked for in CS_OB_FLASH_HOLD_MS
  if FFlashing then
  begin
    vAny := False;
    for i := 0 to High(FFlashDir) do
      if FFlashDir[i] <> 0 then
      begin
        if FNowMs - FFlashStart[i] >= CS_OB_FLASH_MS then
        begin
          FFlashDir[i] := 0;
          FFlashClear := True;
        end
        else
          vAny := True;
      end;
    FFlashing := vAny;
  end;
  if sgcTraderOBFlashClearDue(FFlashClear, aFrame, FNowMs, FLastFrameMs,
    CS_OB_FLASH_HOLD_MS) then
  begin
    FFlashClear := False;
    if not aFrame then
      DoBookFrame;
  end;
end;

function TsgcTraderOrderBookPanel.IsLatencySensitive: Boolean;
begin
  Result := True;
end;

procedure TsgcTraderOrderBookPanel.DoReleaseMarketData;
var
  vKey, vSymbol: string;
begin
  // off screen: the subscription and the book go, the target stays
  vKey := FBrokerKey;
  vSymbol := FSymbol;
  DoSwitch('', '');
  FBrokerKey := vKey;
  FSymbol := vSymbol;
end;

procedure TsgcTraderOrderBookPanel.DoAcquireMarketData;
var
  vKey, vSymbol: string;
begin
  // on screen again: subscribe at once, "No data" until the first read
  vKey := FBrokerKey;
  vSymbol := FSymbol;
  if (FHandle = 0) and (vKey <> '') and (vSymbol <> '') then
    DoSwitch(vKey, vSymbol);
end;

procedure TsgcTraderOrderBookPanel.FrameTick(aNowMs: Int64);
var
  vBook: TsgcTraderHubBook;
  vStatus: TsgcTraderHubStatus;
  vAccount: TsgcTraderHubAccount;
  vChanged, vState, vHadRows: Boolean;
  vRows: Integer;
begin
  FNowMs := aNowMs;
  FFrameAsked := False;
  if Hub = nil then
    Exit;
  DoResolveTarget;
  if FHandle = 0 then
    Exit;
  vChanged := False;
  vState := False;
  if not FInstrumentOk then
  begin
    DoLoadInstrument;
    vChanged := FInstrumentOk;
    vState := vChanged;
  end;
  if Hub.TryReadStatus(FBrokerKey, FStatusVersion, vStatus) then
  begin
    FStatus := vStatus;
    FHasStatus := True;
    vState := True;
  end;
  if Hub.TryReadBook(FHandle, FBookVersion, vBook) then
  begin
    FBook := vBook;
    if FHasBook <> FBook.Valid then
      vState := True;
    FHasBook := FBook.Valid;
    vChanged := True;
  end;
  // the own orders column of the ladder
  if (FView = obvDom) and Hub.TryReadAccount(FBrokerKey, FAccountVersion,
    vAccount) then
  begin
    FOpenOrders := vAccount.OpenOrders;
    vChanged := True;
  end;
  vRows := DoRowsPerSide;
  if vRows <> FRowsPerSide then
  begin
    FRowsPerSide := vRows;
    FBuilt := False;
    if FView = obvBook then
      vChanged := True;
  end;
  if vChanged and FInstrumentOk and FHasBook then
  begin
    vHadRows := DoHasRows;
    DoRefresh;
    if vHadRows <> DoHasRows then
      vState := True;
  end;
  if vState then
    DoShowState;
  DoDomFollow;
  DoTickFlash(FFrameAsked);
  if FExtentDirty then
  begin
    FExtentDirty := False;
    DoBookFrame;
  end;
end;

procedure TsgcTraderOrderBookPanel.ApplyTheme(aTheme: TsgcUITheme);
var
  vDef: TsgcUIThemeDef;
  vBack: TsgcUIColor;
begin
  inherited;
  vDef := sgcUIThemeDef(aTheme);
  vBack := vDef.Background;
  DoSetColors(((vBack shr 16) and $FF) + ((vBack shr 8) and $FF) +
    (vBack and $FF) < 384);
  FToolbar.Theme := aTheme;
  FGrid.Theme := aTheme;
  FDomGrid.Theme := aTheme;
  FChart.Theme := aTheme;
  FBidSeries.Color := FColors.Bid;
  FAskSeries.Color := FColors.Ask;
  FMidLine.Color := sgcUIColorAlpha(vDef.Text, $A0);
  FBody.Color := sgcUIColorToVCL(vDef.Background);
  FDepthHost.Color := FBody.Color;
  FDepthReadout.Font.Color := sgcUIColorToVCL(vDef.Text);
  FGrid.ContentChanged;
  FDomGrid.ContentChanged;
end;

procedure TsgcTraderOrderBookPanel.DoFill(aCanvas: TsgcUICanvas;
  aLeft, aTop, aRight, aBottom: Integer; aColor: TsgcUIColor);
begin
  aCanvas.BeginPath;
  aCanvas.Rectangle(aLeft, aTop, aRight, aBottom);
  aCanvas.FillPath(aColor);
end;

procedure TsgcTraderOrderBookPanel.OnToolbarItemClick(Sender: TObject;
  aItem: TsgcToolbarItem);
var
  i: Integer;
  v: TsgcTraderOBView;
begin
  if aItem = FCentreItem then
  begin
    CentreLadder;
    Exit;
  end;
  for v := Low(TsgcTraderOBView) to High(TsgcTraderOBView) do
    if FViewItems[v] = aItem then
    begin
      DoSetView(v);
      Exit;
    end;
  for i := 0 to High(FGroupItems) do
    if FGroupItems[i] = aItem then
    begin
      DoSetGrouping(i);
      Break;
    end;
end;

procedure TsgcTraderOrderBookPanel.OnDepthCrosshair(Sender: TObject;
  const aHit: TsgcChartHitInfo);
var
  vTicks, vCum: Int64;
  vText: string;
begin
  if (aHit.Series = nil) or not FInstrumentOk or (FTickD <= 0) then
    Exit;
  vTicks := Round(aHit.XValue / FTickD);
  if aHit.Series = FBidSeries then
    vCum := sgcTraderOBDepthCumAt(FAllBids, FAllBidCount, obsBid, vTicks)
  else if aHit.Series = FAskSeries then
    vCum := sgcTraderOBDepthCumAt(FAllAsks, FAllAskCount, obsAsk, vTicks)
  else
    Exit;
  vText := sgcTraderOBDepthReadout(vTicks, vCum, FTick, FLot, FPriceDecimals,
    FQtyDecimals);
  if vText <> FReadoutText then
  begin
    FReadoutText := vText;
    FDepthReadout.Caption := vText;
  end;
end;

procedure TsgcTraderOrderBookPanel.OnDomCellClick(Sender: TObject;
  aRow, aCol: Integer);
begin
  if (aRow < 0) or (aRow > High(FLadderPrev)) or not Assigned(FOnPricePicked)
  then
    Exit;
  case aCol of
    0:
      FOnPricePicked(Self, TsgcTraderDecimal.FromTicks(FLadderPrev[aRow]
        .PriceTicks, FTick), obsBid);
    2:
      FOnPricePicked(Self, TsgcTraderDecimal.FromTicks(FLadderPrev[aRow]
        .PriceTicks, FTick), obsAsk);
  end;
end;

procedure TsgcTraderOrderBookPanel.OnDomCellStyle(Sender: TObject;
  aRow, aCol: Integer; var aBack, aFore: TsgcUIColor; var aBold: Boolean);
begin
  if (aRow < 0) or (aRow > High(FLadderPrev)) then
    Exit;
  case aCol of
    0:
      aFore := FColors.Bid;
    1:
      aBold := (FLadderPrev[aRow].PriceTicks = FBestBidTicks) or
        (FLadderPrev[aRow].PriceTicks = FBestAskTicks);
    2:
      aFore := FColors.Ask;
    3:
      begin
        aBold := True;
        if FLadderPrev[aRow].OwnSellLots > FLadderPrev[aRow].OwnBuyLots then
          aFore := FColors.Ask
        else
          aFore := FColors.Bid;
      end;
  end;
end;

procedure TsgcTraderOrderBookPanel.OnDomCustomDrawCell(Sender: TObject;
  aCanvas: TsgcUICanvas; aRow, aCol, aLeft, aTop, aRight, aBottom: Integer;
  aState: TsgcGridCellDrawStates; var aDefaultDraw: Boolean);
var
  vWidth: Integer;
  vRow: TsgcTraderOBLadderRow;
begin
  if (aRow < 0) or (aRow > High(FLadderPrev)) then
    Exit;
  vRow := FLadderPrev[aRow];
  // the best bid and best ask rows
  if vRow.PriceTicks = FBestBidTicks then
    DoFill(aCanvas, aLeft, aTop, aRight, aBottom, sgcUIColorAlpha(FColors.Bid,
      CS_OB_HIGHLIGHT_ALPHA))
  else if vRow.PriceTicks = FBestAskTicks then
    DoFill(aCanvas, aLeft, aTop, aRight, aBottom, sgcUIColorAlpha(FColors.Ask,
      CS_OB_HIGHLIGHT_ALPHA));
  if FLadderMaxLots <= 0 then
    Exit;
  case aCol of
    0:
      if vRow.BidLots > 0 then
      begin
        // the bid bar grows from the price column to the left
        vWidth := Round((aRight - aLeft) * vRow.BidLots / FLadderMaxLots);
        DoFill(aCanvas, aRight - vWidth, aTop + 1, aRight, aBottom - 1,
          sgcUIColorAlpha(FColors.Bid, FColors.BarAlpha));
      end;
    2:
      if vRow.AskLots > 0 then
      begin
        vWidth := Round((aRight - aLeft) * vRow.AskLots / FLadderMaxLots);
        DoFill(aCanvas, aLeft, aTop + 1, aLeft + vWidth, aBottom - 1,
          sgcUIColorAlpha(FColors.Ask, FColors.BarAlpha));
      end;
    3:
      if vRow.OwnBuyLots + vRow.OwnSellLots > 0 then
      begin
        if vRow.OwnSellLots > vRow.OwnBuyLots then
          DoFill(aCanvas, aLeft, aTop, aRight, aBottom,
            sgcUIColorAlpha(FColors.Ask, CS_OB_OWN_ALPHA))
        else
          DoFill(aCanvas, aLeft, aTop, aRight, aBottom,
            sgcUIColorAlpha(FColors.Bid, CS_OB_OWN_ALPHA));
      end;
  end;
end;

procedure TsgcTraderOrderBookPanel.OnDomMouseEnter(Sender: TObject);
begin
  FDomMouseOver := True;
end;

procedure TsgcTraderOrderBookPanel.OnDomMouseLeave(Sender: TObject);
begin
  FDomMouseOver := False;
end;

procedure TsgcTraderOrderBookPanel.OnDomKeyDown(Sender: TObject; var Key: Word;
  Shift: TShiftState);
begin
  if Key = VK_HOME then
  begin
    Key := 0;
    CentreLadder;
  end;
end;

procedure TsgcTraderOrderBookPanel.OnGridCellClick(Sender: TObject;
  aRow, aCol: Integer);
begin
  if (aRow < 0) or (aRow > High(FPrev)) or not Assigned(FOnPricePicked) then
    Exit;
  case FPrev[aRow].Kind of
    obrAsk:
      FOnPricePicked(Self, TsgcTraderDecimal.FromTicks(FPrev[aRow].PriceTicks,
        FTick), obsAsk);
    obrBid:
      FOnPricePicked(Self, TsgcTraderDecimal.FromTicks(FPrev[aRow].PriceTicks,
        FTick), obsBid);
  end;
end;

procedure TsgcTraderOrderBookPanel.OnGridCellStyle(Sender: TObject;
  aRow, aCol: Integer; var aBack, aFore: TsgcUIColor; var aBold: Boolean);
begin
  if (aRow < 0) or (aRow > High(FPrev)) then
    Exit;
  case FPrev[aRow].Kind of
    obrAsk:
      if aCol = 0 then
        aFore := FColors.Ask;
    obrBid:
      if aCol = 0 then
        aFore := FColors.Bid;
    obrSpread:
      aBold := True;
  end;
end;

procedure TsgcTraderOrderBookPanel.OnGridCustomDrawCell(Sender: TObject;
  aCanvas: TsgcUICanvas; aRow, aCol, aLeft, aTop, aRight, aBottom: Integer;
  aState: TsgcGridCellDrawStates; var aDefaultDraw: Boolean);
var
  vColor: TsgcUIColor;
  vBarLeft, vLeft: Integer;
  vElapsed: Int64;
begin
  // the row extents (DPI safe), taken from the painted cells
  if (aCol = 0) and (aLeft <> FRowLeft) then
  begin
    FRowLeft := aLeft;
    FExtentDirty := True;
  end;
  if (aCol = 2) and (aRight <> FRowRight) then
  begin
    FRowRight := aRight;
    FExtentDirty := True;
  end;
  if (aRow < 0) or (aRow > High(FPrev)) then
    Exit;
  if not(FPrev[aRow].Kind in [obrAsk, obrBid]) then
    Exit;
  if FPrev[aRow].Kind = obrAsk then
    vColor := FColors.Ask
  else
    vColor := FColors.Bid;
  // cumulative depth bar, from the right edge of the row
  if (FMaxCum > 0) and (FRowRight > FRowLeft) then
  begin
    vBarLeft := FRowRight - sgcTraderOBBarWidth(FPrev[aRow], FMaxCum,
      FRowRight - FRowLeft);
    vLeft := aLeft;
    if vBarLeft > vLeft then
      vLeft := vBarLeft;
    if vLeft < aRight then
      DoFill(aCanvas, vLeft, aTop, aRight, aBottom,
        sgcUIColorAlpha(vColor, FColors.BarAlpha));
  end;
  // size change flash, fading out in CS_OB_FLASH_MS
  if (aCol = 1) and (aRow <= High(FFlashDir)) and (FFlashDir[aRow] <> 0) then
  begin
    vElapsed := FNowMs - FFlashStart[aRow];
    if (vElapsed >= 0) and (vElapsed < CS_OB_FLASH_MS) then
    begin
      if FFlashDir[aRow] > 0 then
        vColor := FColors.FlashUp
      else
        vColor := FColors.FlashDown;
      DoFill(aCanvas, aLeft, aTop, aRight, aBottom,
        sgcUIColorAlpha(vColor, Round(FColors.FlashAlpha * (CS_OB_FLASH_MS -
        vElapsed) / CS_OB_FLASH_MS)));
    end;
  end;
end;

end.
