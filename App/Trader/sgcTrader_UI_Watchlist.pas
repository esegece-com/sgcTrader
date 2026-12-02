{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Watchlist;

{$I sgcVer.inc}
{ the watchlist: rows of (broker, symbol) in a TsgcVCLGrid with the last
  price (250 ms flash on change), the 24h change, the 24h quote volume and a
  sparkline of the last 24 hours.

  Each row holds two hub subscriptions: the ticker (last, change, volume)
  and the 1h candles (the sparkline, 24 points). The hub counts references
  per broker, symbol, stream and interval, so a chart on the same symbol and
  interval shares the stream; the history comes from one RequestCandles call
  per row once market data is live, so the sparkline is full at start.

  The rows live in watchlist.json in the data folder (sgcTraderDataFolder).
  Selecting a row sets the symbol of the link group of the panel
  (Hub.SetLinkSymbol); the Delete key removes the selected row; the box on
  top adds a symbol (checked with Hub.TryGetInstrument). }

interface

uses
  System.SysUtils, System.Classes, System.Variants, System.IOUtils,
  System.Math, System.Generics.Collections, Winapi.Windows, Vcl.Controls,
  Vcl.StdCtrls,
  Vcl.Forms, Vcl.Graphics,
  // sgc
  sgcUICore_Canvas, sgcUICore_Theme, sgcUICore_Theme_VCL, sgcUICore_VCL,
  sgcGrid_Columns,
  sgcGrid_Render, sgcGrid_VCL,
  sgcTrader_Types, sgcTrader_Candles, sgcTrader_Broker, sgcTrader_Hub,
  sgcTrader_UI_Panel, sgcTrader_UI_Trades_Logic, sgcTrader_UI_Watchlist_Logic;

type
  TsgcTraderWatchRow = class
  public
    Item: TsgcTraderWatchItem;
    Key: string;
    TickerHandle: Integer;
    CandleHandle: Integer;
    TickerVersion: Int64;
    CandleVersion: Int64;
    Requested: Boolean;
    RequestAt: Int64;
    HasInstrument: Boolean;
    PriceDecimals: Integer;
    HasLast: Boolean;
    Last: Double;
    Change: Double;
    FlashAt: Int64;
    FlashUp: Boolean;
    { the lengths of the last, change and volume texts: another length can
      need other column widths }
    TextShape: Integer;
    { the texts and sparkline points in the grid: a cell is updated only when
      its value changed }
    Cells: TsgcTraderWatchCells;
    Spark: TArray<Double>;
    { the panel tick in which the row was last in view }
    SeenTick: Int64;
  end;

  { the symbols the user watches }
  TsgcTraderWatchlistPanel = class(TsgcTraderPanel)
  private
    FGrid: TsgcVCLGrid;
    FAdd: TEdit;
    FHeader: TLabel;
    FRows: TObjectList<TsgcTraderWatchRow>;
    FByKey: TDictionary<string, TsgcTraderWatchRow>;
    FLoaded: Boolean;
    FBrokerKey: string;
    { Hub.ActiveBrokerVersion when FBrokerKey was taken }
    FSourceVersion: Int64;
    // the instruments version of FBrokerKey the default rows were checked at
    FVenueVersion: Int64;
    FStatusVersion: Int64;
    FLive: Boolean;
    FStatusText: string;
    FNow: Int64;
    FFlashUntil: Int64;
    FNextTicker: Int64;
    FNextCandles: Int64;
    FTickNo: Int64;
    FInTick: Boolean;
    FChanged: Boolean;
    FColors: TsgcTraderMoveColors;
    FBack: TsgcUIColor;
    FError: TsgcUIColor;
    FText: TsgcUIColor;
    FLayoutWidth: Integer;
    FLayoutPPI: Integer;
    FLayoutDirty: Boolean;
    function DoFileName: string;
    procedure DoLayoutColumns;
    procedure DoLoad;
    procedure DoSave;
    procedure DoFollowSource(const aKey: string);
    function DoAddRow(const aItem: TsgcTraderWatchItem): TsgcTraderWatchRow;
    procedure DoRemoveRow(aRow: TsgcTraderWatchRow);
    procedure DoCheckStatus;
    procedure DoUpdateHeader;
    procedure DoReadTicker(aRow: TsgcTraderWatchRow);
    procedure DoReadCandles(aRow: TsgcTraderWatchRow);
    procedure DoMarkVisible;
    procedure DoBeginChange;
    function DoSelectedRow: TsgcTraderWatchRow;
    procedure DoAddSymbol(const aText: string);
    procedure AddKeyPress(Sender: TObject; var Key: Char);
    procedure GridKeyDown(Sender: TObject; var Key: Word; Shift: TShiftState);
    procedure GridSelectionChange(Sender: TObject);
    procedure GridGetCellStyle(Sender: TObject; aRow, aCol: Integer;
      var aBack, aFore: TsgcUIColor; var aBold: Boolean);
    procedure GridGetCellHint(Sender: TObject; aRow, aCol: Integer;
      var aHint: string);
  protected
    procedure DoReleaseMarketData; override;
    procedure DoAcquireMarketData; override;
  public
    constructor Create(aOwner: TComponent); override;
    destructor Destroy; override;
    procedure FrameTick(aNowMs: Int64); override;
    procedure ApplyTheme(aTheme: TsgcUITheme); override;
  end;

implementation

{$R *.dfm}

uses
  sgcTrader_UI_Workspace, sgcTrader_UI_Trades, sgcTrader_UI_Main_Logic;

const
  CS_F_SYMBOL = 'symbol';
  CS_F_LAST = 'last';
  CS_F_CHANGE = 'change';
  CS_F_VOLUME = 'volume';
  CS_F_SPARK = 'spark';
  CS_COL_SYMBOL = 0;
  CS_COL_LAST = 1;
  CS_COL_CHANGE = 2;
  { a history request without bars is sent again after this time }
  CS_REQUEST_RETRY_MS = 20000;
  CS_SPARK_CANDLES = 25;
  { the smallest sparkline width in DIPs }
  CS_SPARK_MIN_WIDTH = 40;

constructor TsgcTraderWatchlistPanel.Create(aOwner: TComponent);
var
  oCol: TsgcGridColumn;
begin
  inherited Create(aOwner);
  Title := 'Watchlist';
  FRows := TObjectList<TsgcTraderWatchRow>.Create(True);
  FByKey := TDictionary<string, TsgcTraderWatchRow>.Create;
  FLive := True;
  FColors := sgcTraderMoveColors(True);
  FBack := CS_UI_DARK_BACKGROUND;
  FText := CS_UI_DARK_TEXT;
  FError := FColors.Down;
  FAdd := TEdit.Create(Self);
  FAdd.Parent := Self;
  FAdd.Align := alTop;
  FAdd.AlignWithMargins := True;
  FAdd.Margins.SetBounds(6, 6, 6, 2);
  FAdd.TextHint := 'Add symbol (ADA/USDT), Enter';
  FAdd.OnKeyPress := AddKeyPress;
  FHeader := TLabel.Create(Self);
  FHeader.Parent := Self;
  FHeader.Align := alTop;
  FHeader.AutoSize := False;
  FHeader.Height := 18;
  FHeader.Layout := tlCenter;
  FHeader.Transparent := True;
  FHeader.AlignWithMargins := True;
  FHeader.Margins.SetBounds(8, 0, 8, 0);
  FHeader.Top := FAdd.Top + FAdd.Height + 10;
  FGrid := TsgcVCLGrid.Create(Self);
  FGrid.Parent := Self;
  FGrid.Align := alClient;
  FGrid.RowHeight := 24;
  FGrid.HeaderHeight := 22;
  FGrid.GridLinesH := False;
  FGrid.GridLinesV := False;
  // the grid flash animates every changed cell for 800 ms with global colours
  // through the shared sgcUI frame clock (a 30 to 60 Hz repaint while prices
  // move): the last price flash is drawn in GridGetCellStyle instead
  FGrid.FlashChanges := False;
  // the first widths only: DoLayoutColumns sets the widths from the grid
  // measure of the headers and cells in the client width
  oCol := FGrid.Columns.Add(CS_F_SYMBOL, 'Symbol', gdtText);
  oCol.Width := 46;
  oCol := FGrid.Columns.Add(CS_F_LAST, 'Last', gdtText);
  oCol.Width := 68;
  oCol.Alignment := gaRight;
  oCol := FGrid.Columns.Add(CS_F_CHANGE, 'Chg', gdtText);
  oCol.Width := 56;
  oCol.Alignment := gaRight;
  oCol := FGrid.Columns.Add(CS_F_VOLUME, 'Vol', gdtText);
  oCol.Width := 50;
  oCol.Alignment := gaRight;
  oCol := FGrid.Columns.Add(CS_F_SPARK, '24h', gdtText);
  oCol.Width := 40;
  oCol.CellKind := gcdSparkline;
  oCol.SparklineKind := gskLine;
  FGrid.AutoFitColumns := False;
  FLayoutDirty := True;
  FGrid.OnGetCellStyle := GridGetCellStyle;
  // the symbol cell shows a short text, its hint the unified symbol
  FGrid.ShowHint := True;
  FGrid.OnGetCellHint := GridGetCellHint;
  FGrid.OnSelectionChange := GridSelectionChange;
  FGrid.OnKeyDown := GridKeyDown;
end;

destructor TsgcTraderWatchlistPanel.Destroy;
var
  i: Integer;
begin
  if Hub <> nil then
    for i := 0 to FRows.Count - 1 do
    begin
      if FRows[i].TickerHandle <> 0 then
        Hub.Unsubscribe(FRows[i].TickerHandle);
      if FRows[i].CandleHandle <> 0 then
        Hub.Unsubscribe(FRows[i].CandleHandle);
    end;
  inherited;
  FByKey.Free;
  FRows.Free;
end;

function TsgcTraderWatchlistPanel.DoFileName: string;
begin
  Result := TPath.Combine(sgcTraderDataFolder, CS_TRADER_WATCH_FILE);
end;

procedure TsgcTraderWatchlistPanel.DoLoad;
var
  vItems: TsgcTraderWatchItems;
  vFile, vSource: string;
  vFollow: Boolean;
  i: Integer;
begin
  vItems := nil;
  vFollow := False;
  vFile := DoFileName;
  try
    if not TFile.Exists(vFile) or not sgcTraderWatchFromJSON
      (TFile.ReadAllText(vFile, TEncoding.UTF8), vItems, vSource) then
      vItems := sgcTraderWatchDefault(FBrokerKey)
    else
    begin
      // a file without a source has the default rows of the first paper
      // broker; the default rows follow the source the panel has now
      if vSource = '' then
        vSource := sgcTraderDefaultBrokerKey(Hub);
      vFollow := not SameText(vSource, FBrokerKey);
      if vFollow then
        vItems := sgcTraderWatchFollow(vItems, vSource, FBrokerKey);
    end;
  except
    // an unreadable file: the default rows, the file is written again on
    // the first change
    vItems := sgcTraderWatchDefault(FBrokerKey);
    vFollow := False;
  end;
  FGrid.Data.BeginUpdate;
  try
    for i := 0 to High(vItems) do
      DoAddRow(vItems[i]);
  finally
    FGrid.Data.EndUpdate;
  end;
  if vFollow then
    DoSave;
end;

procedure TsgcTraderWatchlistPanel.DoSave;
var
  vItems: TsgcTraderWatchItems;
  i: Integer;
begin
  SetLength(vItems, FRows.Count);
  for i := 0 to FRows.Count - 1 do
    vItems[i] := FRows[i].Item;
  try
    ForceDirectories(ExtractFilePath(DoFileName));
    TFile.WriteAllText(DoFileName, sgcTraderWatchToJSON(vItems, FBrokerKey),
      TEncoding.UTF8);
  except
    on E: Exception do
    begin
      FStatusText := 'Watchlist not saved: ' + E.Message;
      DoUpdateHeader;
    end;
  end;
end;

procedure TsgcTraderWatchlistPanel.DoReleaseMarketData;
var
  i: Integer;
begin
  // off screen: the ticker and candle subscriptions go, the rows stay
  for i := 0 to FRows.Count - 1 do
  begin
    if FRows[i].TickerHandle <> 0 then
      Hub.Unsubscribe(FRows[i].TickerHandle);
    if FRows[i].CandleHandle <> 0 then
      Hub.Unsubscribe(FRows[i].CandleHandle);
    FRows[i].TickerHandle := 0;
    FRows[i].CandleHandle := 0;
    FRows[i].TickerVersion := 0;
    FRows[i].CandleVersion := 0;
  end;
end;

procedure TsgcTraderWatchlistPanel.DoAcquireMarketData;
var
  i: Integer;
begin
  // on screen again: every row subscribes at once
  for i := 0 to FRows.Count - 1 do
  begin
    if FRows[i].TickerHandle = 0 then
      FRows[i].TickerHandle := Hub.Subscribe(FRows[i].Item.BrokerKey,
        FRows[i].Item.Symbol, stTicker);
    if FRows[i].CandleHandle = 0 then
      FRows[i].CandleHandle := Hub.Subscribe(FRows[i].Item.BrokerKey,
        FRows[i].Item.Symbol, stCandles, ti1h);
  end;
end;

procedure TsgcTraderWatchlistPanel.DoFollowSource(const aKey: string);
var
  vItems, vOld: TsgcTraderWatchItems;
  vHandles: TArray<Integer>;
  i: Integer;
begin
  SetLength(vItems, FRows.Count);
  for i := 0 to FRows.Count - 1 do
    vItems[i] := FRows[i].Item;
  if SameText(aKey, FBrokerKey) then
  begin
    // the instruments of the venue came: the default rows it does not list
    // move to symbols it holds
    vOld := vItems;
    if not sgcTraderWatchVenueRows(vOld, aKey, vItems) then
      Exit;
  end
  else
  begin
    vItems := sgcTraderWatchFollow(vItems, FBrokerKey, aKey);
    FVenueVersion := 0;
  end;
  FBrokerKey := aKey;
  // the rows again, the default rows first; the old handles are released
  // after the new subscriptions so the streams of the rows that stay keep
  // running
  SetLength(vHandles, 2 * FRows.Count);
  for i := 0 to FRows.Count - 1 do
  begin
    vHandles[2 * i] := FRows[i].TickerHandle;
    vHandles[2 * i + 1] := FRows[i].CandleHandle;
  end;
  FGrid.Data.BeginUpdate;
  try
    for i := FRows.Count - 1 downto 0 do
      FGrid.Data.DeleteRow(FRows[i].Key);
    FByKey.Clear;
    FRows.Clear;
    for i := 0 to High(vItems) do
      DoAddRow(vItems[i]);
  finally
    FGrid.Data.EndUpdate;
  end;
  for i := 0 to High(vHandles) do
    if vHandles[i] <> 0 then
      Hub.Unsubscribe(vHandles[i]);
  FStatusVersion := 0;
  FStatusText := '';
  DoUpdateHeader;
  DoSave;
end;

function TsgcTraderWatchlistPanel.DoAddRow(const aItem: TsgcTraderWatchItem)
  : TsgcTraderWatchRow;
begin
  Result := TsgcTraderWatchRow.Create;
  Result.Item := aItem;
  Result.Key := aItem.BrokerKey + '|' + aItem.Symbol;
  Result.PriceDecimals := -1;
  FRows.Add(Result);
  FByKey.AddOrSetValue(Result.Key, Result);
  Result.TickerHandle := Hub.Subscribe(aItem.BrokerKey, aItem.Symbol, stTicker);
  Result.CandleHandle := Hub.Subscribe(aItem.BrokerKey, aItem.Symbol,
    stCandles, ti1h);
  FGrid.Data.AppendRow(Result.Key, [sgcTraderWatchSymbolText(aItem.Symbol),
    Null, Null, Null, Null]);
  FLayoutDirty := True;
end;

procedure TsgcTraderWatchlistPanel.DoRemoveRow(aRow: TsgcTraderWatchRow);
begin
  if aRow.TickerHandle <> 0 then
    Hub.Unsubscribe(aRow.TickerHandle);
  if aRow.CandleHandle <> 0 then
    Hub.Unsubscribe(aRow.CandleHandle);
  FGrid.Data.DeleteRow(aRow.Key);
  FByKey.Remove(aRow.Key);
  FRows.Remove(aRow);
  FLayoutDirty := True;
end;

procedure TsgcTraderWatchlistPanel.DoLayoutColumns;
var
  vNeed, vWidths: TsgcTraderWatchWidths;
  vAvail, i: Integer;
  oCol: TsgcGridColumn;
begin
  FLayoutWidth := FGrid.ClientWidth;
  // the PPI the grid paints with (the form zoom included)
  FLayoutPPI := sgcUIVCLZoomedPPI(FGrid);
  FLayoutDirty := False;
  // the client width in DIPs, the unit of the column widths
  vAvail := Trunc(FGrid.ClientWidth * 96 / Max(1, FLayoutPPI));
  if (vAvail <= 0) or (FGrid.Columns.Count <> Length(vNeed)) then
    Exit;
  // the grid measure of the header and the cells (padding included) in
  // DIPs, plus 1 DIP for the rounding to device pixels
  for i := 0 to High(vNeed) do
    vNeed[i] := FGrid.Renderer.BestFitWidth(FGrid.Data, nil, i) + 1;
  vNeed[CS_TRADER_WATCH_COL_SPARK] := CS_SPARK_MIN_WIDTH;
  vWidths := sgcTraderWatchColumnWidths(vAvail, vNeed);
  FGrid.Columns.BeginUpdate;
  try
    for i := 0 to High(vWidths) do
    begin
      oCol := FGrid.Columns[i];
      if oCol.Visible <> (vWidths[i] > 0) then
        oCol.Visible := vWidths[i] > 0;
      if (vWidths[i] > 0) and (oCol.Width <> vWidths[i]) then
        oCol.Width := vWidths[i];
    end;
  finally
    FGrid.Columns.EndUpdate;
  end;
end;

function TsgcTraderWatchlistPanel.DoSelectedRow: TsgcTraderWatchRow;
var
  vKey: string;
begin
  Result := nil;
  if (FGrid.SelectedRow < 0) or (FGrid.SelectedRow >= FGrid.Data.ViewCount) then
    Exit;
  vKey := FGrid.Data.KeyOf(FGrid.SelectedRow);
  if not FByKey.TryGetValue(vKey, Result) then
    Result := nil;
end;

procedure TsgcTraderWatchlistPanel.DoAddSymbol(const aText: string);
var
  vCandidates: TArray<string>;
  vInstrument: TsgcTraderInstrument;
  vItem: TsgcTraderWatchItem;
  i: Integer;
begin
  if (Hub = nil) or (FBrokerKey = '') then
    Exit;
  vCandidates := sgcTraderSymbolCandidates(aText);
  for i := 0 to High(vCandidates) do
    if Hub.TryGetInstrument(FBrokerKey, vCandidates[i], vInstrument) then
    begin
      vItem.BrokerKey := FBrokerKey;
      vItem.Symbol := vCandidates[i];
      if FByKey.ContainsKey(vItem.BrokerKey + '|' + vItem.Symbol) then
        FStatusText := vItem.Symbol + ' is already in the list'
      else
      begin
        DoAddRow(vItem);
        DoSave;
        FStatusText := '';
        FAdd.Text := '';
      end;
      FAdd.Font.Color := sgcUIColorToVCL(FText);
      DoUpdateHeader;
      Exit;
    end;
  FAdd.Font.Color := sgcUIColorToVCL(FError);
  FStatusText := 'Unknown symbol ' + Trim(aText);
  DoUpdateHeader;
end;

procedure TsgcTraderWatchlistPanel.AddKeyPress(Sender: TObject; var Key: Char);
begin
  if Key = #13 then
  begin
    Key := #0;
    DoAddSymbol(FAdd.Text);
  end
  else if FAdd.Font.Color <> sgcUIColorToVCL(FText) then
    FAdd.Font.Color := sgcUIColorToVCL(FText);
end;

procedure TsgcTraderWatchlistPanel.GridKeyDown(Sender: TObject; var Key: Word;
  Shift: TShiftState);
var
  oRow: TsgcTraderWatchRow;
begin
  if (Key <> VK_DELETE) or (Shift <> []) then
    Exit;
  oRow := DoSelectedRow;
  if oRow = nil then
    Exit;
  Key := 0;
  DoRemoveRow(oRow);
  DoSave;
end;

procedure TsgcTraderWatchlistPanel.GridSelectionChange(Sender: TObject);
var
  oRow: TsgcTraderWatchRow;
begin
  oRow := DoSelectedRow;
  if (oRow <> nil) and (Hub <> nil) then
    Hub.SetLinkSymbol(LinkColor, oRow.Item.BrokerKey, oRow.Item.Symbol);
end;

procedure TsgcTraderWatchlistPanel.DoCheckStatus;
var
  vStatus: TsgcTraderHubStatus;
  vText: string;
begin
  if not Hub.TryReadStatus(FBrokerKey, FStatusVersion, vStatus) then
    Exit;
  FLive := vStatus.MarketDataLive;
  if FLive then
    vText := ''
  else if vStatus.BlockReason <> '' then
    vText := 'Market data offline: ' + vStatus.BlockReason
  else
    vText := 'Market data offline';
  if vText <> FStatusText then
  begin
    FStatusText := vText;
    DoUpdateHeader;
  end;
end;

procedure TsgcTraderWatchlistPanel.DoUpdateHeader;
begin
  if FStatusText <> '' then
    FHeader.Caption := FStatusText
  else
    FHeader.Caption := FBrokerKey;
end;

procedure TsgcTraderWatchlistPanel.DoReadTicker(aRow: TsgcTraderWatchRow);
var
  vTicker: TsgcTraderHubTicker;
  vInstrument: TsgcTraderInstrument;
  vVolume: Double;
  vText, vChange, vVolumeText: string;
  vShape: Integer;
  vCells: TsgcTraderWatchCells;
  vMask: Integer;
begin
  if not Hub.TryReadTicker(aRow.TickerHandle, aRow.TickerVersion, vTicker) or
    (vTicker.Ticker.Last <= 0) then
    Exit;
  if not aRow.HasInstrument and Hub.TryGetInstrument(aRow.Item.BrokerKey,
    aRow.Item.Symbol, vInstrument) then
  begin
    aRow.HasInstrument := True;
    aRow.PriceDecimals := sgcTraderStepDecimals(vInstrument.PriceTick);
  end;
  if aRow.HasLast and (vTicker.Ticker.Last <> aRow.Last) then
  begin
    aRow.FlashAt := FNow;
    aRow.FlashUp := vTicker.Ticker.Last > aRow.Last;
    if FNow + CS_TRADER_FLASH_MS > FFlashUntil then
      FFlashUntil := FNow + CS_TRADER_FLASH_MS;
  end;
  aRow.HasLast := True;
  aRow.Last := vTicker.Ticker.Last;
  aRow.Change := vTicker.Ticker.Change24hPct;
  if aRow.PriceDecimals >= 0 then
    vText := FormatFloat('0.' + StringOfChar('0', aRow.PriceDecimals),
      aRow.Last, TFormatSettings.Invariant)
  else
    vText := FloatToStr(aRow.Last, TFormatSettings.Invariant);
  if aRow.PriceDecimals = 0 then
    vText := FormatFloat('0', aRow.Last, TFormatSettings.Invariant);
  vVolume := vTicker.Ticker.QuoteVolume24h;
  if vVolume <= 0 then
    vVolume := vTicker.Ticker.Volume24h;
  vChange := sgcTraderChangePctText(aRow.Change);
  vVolumeText := sgcTraderCompactVolume(vVolume);
  vShape := Length(vText) or (Length(vChange) shl 8) or
    (Length(vVolumeText) shl 16);
  if vShape <> aRow.TextShape then
  begin
    aRow.TextShape := vShape;
    FLayoutDirty := True;
  end;
  // only the cells whose text changed
  vCells.Last := vText;
  vCells.Change := vChange;
  vCells.Volume := vVolumeText;
  vMask := sgcTraderWatchChangedCells(aRow.Cells, vCells);
  if vMask = 0 then
    Exit;
  aRow.Cells := vCells;
  DoBeginChange;
  if vMask and CS_TRADER_WATCH_CELL_LAST <> 0 then
    FGrid.Data.UpdateCell(aRow.Key, CS_F_LAST, vText);
  if vMask and CS_TRADER_WATCH_CELL_CHANGE <> 0 then
    FGrid.Data.UpdateCell(aRow.Key, CS_F_CHANGE, vChange);
  if vMask and CS_TRADER_WATCH_CELL_VOLUME <> 0 then
    FGrid.Data.UpdateCell(aRow.Key, CS_F_VOLUME, vVolumeText);
end;

procedure TsgcTraderWatchlistPanel.DoReadCandles(aRow: TsgcTraderWatchRow);
var
  vCandles: TsgcTraderHubCandles;
  oSeries: TsgcTraderCandleSeries;
  vPoints: TArray<Double>;
  vValue: Variant;
  i: Integer;
begin
  if aRow.CandleHandle = 0 then
    Exit;
  // the history once market data is live (the instruments are loaded then)
  if FLive and (not aRow.Requested or
    ((FNow - aRow.RequestAt > CS_REQUEST_RETRY_MS) and (aRow.CandleVersion = 0)))
  then
  begin
    aRow.Requested := Hub.RequestCandles(aRow.CandleHandle, 0,
      CS_SPARK_CANDLES);
    aRow.RequestAt := FNow;
  end;
  if not Hub.TryReadCandles(aRow.CandleHandle, aRow.CandleVersion, vCandles)
  then
    Exit;
  oSeries := Hub.CandleSeries(aRow.CandleHandle);
  if oSeries = nil then
    Exit;
  vPoints := sgcTraderSparkPoints(oSeries.CopyLast(CS_SPARK_CANDLES),
    vCandles.NewestOpenTime + 3600000, CS_TRADER_WATCH_DAY_MS,
    CS_TRADER_WATCH_SPARK_POINTS);
  if (Length(vPoints) < 2) or sgcTraderWatchSamePoints(aRow.Spark, vPoints) then
    Exit;
  aRow.Spark := vPoints;
  vValue := VarArrayCreate([0, High(vPoints)], varDouble);
  for i := 0 to High(vPoints) do
    vValue[i] := vPoints[i];
  DoBeginChange;
  FGrid.Data.UpdateCell(aRow.Key, CS_F_SPARK, vValue);
end;

procedure TsgcTraderWatchlistPanel.DoMarkVisible;
var
  vFirst, vLast, r: Integer;
  oRow: TsgcTraderWatchRow;
begin
  if not FGrid.Showing then
    Exit;
  vFirst := Max(0, FGrid.TopRow);
  // below the last row there is no row: every row from the top is in view
  vLast := FGrid.RowAt(4, FGrid.ClientHeight - 2);
  if (vLast < 0) or (vLast >= FRows.Count) then
    vLast := FRows.Count - 1;
  for r := vFirst to vLast do
    if FByKey.TryGetValue(FGrid.Data.KeyOf(r), oRow) then
      oRow.SeenTick := FTickNo;
end;

procedure TsgcTraderWatchlistPanel.DoBeginChange;
begin
  // the cells changed in one tick reach the grid in one update
  if FInTick and not FChanged then
  begin
    FChanged := True;
    FGrid.Data.BeginUpdate;
  end;
end;

procedure TsgcTraderWatchlistPanel.FrameTick(aNowMs: Int64);
var
  vKey, vSymbol: string;
  i: Integer;
  vCandles: Boolean;
  oRow: TsgcTraderWatchRow;
  vVenue: TArray<string>;
begin
  if Hub = nil then
    Exit;
  FNow := aNowMs;
  if not FLoaded then
  begin
    // the source of the default rows: the active broker and its market
    if not sgcTraderPanelDefaultSource(Hub, vKey, vSymbol) then
      Exit;
    FBrokerKey := vKey;
    FSourceVersion := Hub.ActiveBrokerVersion;
    FLoaded := True;
    DoLoad;
    DoUpdateHeader;
  end
  else if Hub.ActiveBrokerVersion <> FSourceVersion then
  begin
    // the default rows follow another active broker, the rows the user
    // added stay
    FSourceVersion := Hub.ActiveBrokerVersion;
    if sgcTraderPanelDefaultSource(Hub, vKey, vSymbol) and
      not SameText(vKey, FBrokerKey) then
      DoFollowSource(vKey);
  end;
  // the default rows were made before the venue listed its instruments
  if Hub.TryReadInstrumentSymbols(FBrokerKey, FVenueVersion, vVenue) then
    DoFollowSource(FBrokerKey);
  DoCheckStatus;
  // the tickers at most CS_TRADER_WATCH_TICKER_MS apart, the sparklines once
  // per second: a quiet tick changes no cell and paints nothing
  if not sgcTraderWatchGate(aNowMs, FNextTicker, CS_TRADER_WATCH_TICKER_MS) then
    Exit;
  vCandles := sgcTraderWatchGate(aNowMs, FNextCandles,
    CS_TRADER_WATCH_CANDLE_MS);
  Inc(FTickNo);
  DoMarkVisible;
  FInTick := True;
  try
    for i := 0 to FRows.Count - 1 do
    begin
      oRow := FRows[i];
      // a row out of view follows the sparkline cadence, so the sort order
      // stays current
      if (oRow.TickerHandle <> 0) and (vCandles or (oRow.SeenTick = FTickNo))
      then
        DoReadTicker(oRow);
      if vCandles then
        DoReadCandles(oRow);
    end;
  finally
    FInTick := False;
    if FChanged then
    begin
      FChanged := False;
      FGrid.Data.EndUpdate;
    end;
  end;
  // the widths again after a text, a row, the width or the DPI changed
  if FLayoutDirty or (FGrid.ClientWidth <> FLayoutWidth) or
    (sgcUIVCLZoomedPPI(FGrid) <> FLayoutPPI) then
    DoLayoutColumns;
  // the flash fades in ticker steps, one more paint clears it
  if FFlashUntil > 0 then
  begin
    FGrid.Invalidate;
    if aNowMs >= FFlashUntil then
      FFlashUntil := 0;
  end;
end;

procedure TsgcTraderWatchlistPanel.GridGetCellHint(Sender: TObject;
  aRow, aCol: Integer; var aHint: string);
var
  oRow: TsgcTraderWatchRow;
begin
  if (aCol = CS_COL_SYMBOL) and FByKey.TryGetValue(FGrid.Data.KeyOf(aRow), oRow)
  then
    aHint := oRow.Item.Symbol;
end;

procedure TsgcTraderWatchlistPanel.GridGetCellStyle(Sender: TObject;
  aRow, aCol: Integer; var aBack, aFore: TsgcUIColor; var aBold: Boolean);
var
  oRow: TsgcTraderWatchRow;
  vAmount: Double;
  vColor: TsgcUIColor;
begin
  if (aCol <> CS_COL_LAST) and (aCol <> CS_COL_CHANGE) then
    Exit;
  if not FByKey.TryGetValue(FGrid.Data.KeyOf(aRow), oRow) or not oRow.HasLast
  then
    Exit;
  if aCol = CS_COL_CHANGE then
  begin
    if oRow.Change > 0 then
      aFore := FColors.Up
    else if oRow.Change < 0 then
      aFore := FColors.Down;
    Exit;
  end;
  if oRow.FlashAt = 0 then
    Exit;
  vAmount := sgcTraderWatchFlashAmount(FNow - oRow.FlashAt, CS_TRADER_FLASH_MS,
    CS_TRADER_WATCH_TICKER_MS);
  if vAmount <= 0 then
    Exit;
  if oRow.FlashUp then
    vColor := FColors.Up
  else
    vColor := FColors.Down;
  aBack := sgcTraderBlend(FBack, vColor, vAmount);
end;

procedure TsgcTraderWatchlistPanel.ApplyTheme(aTheme: TsgcUITheme);
var
  vDef: TsgcUIThemeDef;
begin
  inherited;
  vDef := sgcUIThemeDef(aTheme);
  FBack := vDef.Background;
  FText := vDef.Text;
  FColors := sgcTraderMoveColors(sgcTraderIsDarkColor(FBack));
  FError := FColors.Down;
  FGrid.Theme := aTheme;
  FHeader.Font.Color := sgcUIColorToVCL(vDef.TextMuted);
  FAdd.Color := sgcUIColorToVCL(vDef.ControlFill);
  FAdd.Font.Color := sgcUIColorToVCL(FText);
  FGrid.Invalidate;
end;

end.
