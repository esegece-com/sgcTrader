{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Account;

{$I sgcVer.inc}

interface

uses
  System.SysUtils, System.Classes, System.Types, System.UITypes,
  System.Generics.Collections,
  Vcl.Graphics, Vcl.Controls, Vcl.StdCtrls, Vcl.ExtCtrls, Vcl.Forms, Vcl.Menus,
  // sgc
  sgcUICore_Canvas, sgcUICore_Canvas_Raster, sgcUICore_Theme,
  sgcUICore_Theme_VCL, sgcUICore_VCL, sgcNavigation_Tabs_VCL,
  sgcNavigation_Dialog,
  sgcNavigation_Dialog_VCL,
  sgcDashboard_KPI, sgcDashboard_KPI_VCL, sgcGrid_Columns, sgcGrid_Render,
  sgcGrid_VCL, sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Broker,
  sgcTrader_Session, sgcTrader_Clock, sgcTrader_Hub, sgcTrader_UI_Panel,
  sgcTrader_UI_Account_Logic;

type
  TsgcTraderAccountTab = (aatPositions, aatOrders, aatHistory, aatFills,
    aatBalances);

  { the account of the selected broker (the broker of the link group, or the
    broker selector with tlcNone): KPI cards (equity, unrealized PnL, margin
    ratio, funding countdown), the positions, open orders, order history,
    fills and balances tabs, and a status strip }
  TsgcTraderAccountPanel = class(TsgcTraderPanel)
  private type
    TTicker = class
    public
      Handle: Integer;
      Version: Int64;
      Last: Double;
      HasFunding: Boolean;
      Funding: TsgcTraderFunding;
      Used: Boolean;
    end;
  private
    FDef: TsgcUIThemeDef;
    FKPIBar: TPanel;
    FEquity: TsgcVCLKPICard;
    FPnL: TsgcVCLKPICard;
    FMargin: TsgcVCLKPICard;
    FFunding: TsgcVCLKPICard;
    { the line heights in DIPs of the card title and value fonts, measured
      once by DoFitCards }
    FCardTitleLine: Double;
    FCardValueLine: Double;
    { the KPI values in one line, shown instead of the cards when they do
      not fit }
    FKPILineBar: TPanel;
    FKPILine: TLabel;
    FStrip: TPanel;
    FStatus: TLabel;
    FBrokerBox: TLabel;
    FBrokerMenu: TPopupMenu;
    FBrokerKeys: TArray<string>;
    FBrokerKey: string;
    FBook: TsgcVCLNavigationNotebook;
    FPages: array [TsgcTraderAccountTab] of TsgcVCLNavigationNotebookPage;
    FGrids: array [TsgcTraderAccountTab] of TsgcVCLGrid;
    FEmpty: array [TsgcTraderAccountTab] of TLabel;
    FRows: array [TsgcTraderAccountTab] of TsgcTraderAccountRows;
    FFields: array [TsgcTraderAccountTab] of TArray<string>;
    FOrdersBar: TPanel;
    FCancelSymbol: TLabel;
    FCancelEvery: TLabel;
    FTickers: TObjectDictionary<string, TTicker>;
    FInstruments: TDictionary<string, TsgcTraderInstrument>;
    FKey: string;
    FSymbol: string;
    FLinkVersion: Int64;
    FLinkSeen: Boolean;
    FStatusVersion: Int64;
    FAccountVersion: Int64;
    FHubStatus: TsgcTraderHubStatus;
    FHasStatus: Boolean;
    FAccount: TsgcTraderHubAccount;
    FHasAccount: Boolean;
    FMarksDirty: Boolean;
    FLastMarksMs: Int64;
    FLastSecond: Int64;
    FFundingSymbol: string;
    FNotice: string;
    FNoticeUntil: Int64;
    FNowMs: Int64;
    procedure DoBuild;
    procedure DoAddTab(aTab: TsgcTraderAccountTab; const aCaption: string;
      const aFields, aCaptions: array of string;
      const aWidths: array of Integer; const aRight: array of Boolean);
    function DoTabCaption(aTab: TsgcTraderAccountTab): string;
    function DoEmptyText(aTab: TsgcTraderAccountTab): string;
    function DoDefaultKey: string;
    procedure DoSetBroker(const aKey: string);
    procedure DoResolveBroker;
    procedure DoFillBrokers;
    function DoInstrument(const aSymbol: string;
      out aInstrument: TsgcTraderInstrument): Boolean;
    function DoQuote: string;
    function DoMark(const aPosition: TsgcTraderPosition): Double;
    procedure DoSyncTickers;
    procedure DoWantTicker(const aSymbol: string);
    procedure DoClearTickers;
    procedure DoApplyRows(aTab: TsgcTraderAccountTab;
      const aKeys: TArray<string>; const aRows: TArray < TArray < string >> );
    procedure DoShowRows(aTab: TsgcTraderAccountTab);
    procedure DoRefreshOrders;
    procedure DoRefreshFills;
    procedure DoRefreshMarks;
    procedure DoRefreshFunding;
    procedure DoRefreshStatus;
    procedure DoResult(const aWhat: string; const aResult: TsgcTraderHubResult);
    function DoConfirm(const aTitle, aText: string): Boolean;
    procedure DoClosePosition(const aSymbol: string);
    procedure DoCancelOrder(aGrid: TsgcVCLGrid; aRow: Integer;
      const aClientOrderId: string);
    procedure DoFitCards;
    procedure DoUpdateKPILine;
    procedure OnBrokerChange(Sender: TObject);
    procedure OnBrokerClick(Sender: TObject);
    procedure OnCancelSymbolClick(Sender: TObject);
    procedure OnCancelEveryClick(Sender: TObject);
    procedure OnGridCellClick(Sender: TObject; aRow, aCol: Integer);
    procedure OnGridCellStyle(Sender: TObject; aRow, aCol: Integer;
      var aBack, aFore: TsgcUIColor; var aBold: Boolean);
  protected
    procedure Resize; override;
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

const
  { the one place of the up / down colours (a colour blind preset can switch
    them later) }
  CS_ACCOUNT_UP: TsgcUIColor = $FF16C784;
  CS_ACCOUNT_DOWN: TsgcUIColor = $FFEA3943;
  CS_ACCOUNT_WARN: TsgcUIColor = $FFF0B90B;
  CS_ACCOUNT_FIELD_ACTION = 'action';
  { the cancel X of an open order row }
  CS_ACCOUNT_CANCEL_TEXT = #$00D7;
  { compact KPI cards, as high as their title and value need (the first
    height until DoFitCards measures); the row collapses when it leaves less
    than CS_ACCOUNT_MIN_ROWS grid rows (the tab strip is about 36 DIPs) }
  CS_ACCOUNT_CARDS_HEIGHT = 72;
  CS_ACCOUNT_TABS_HEIGHT = 36;
  { the title and value font sizes of TsgcDashboardKPI.Render, DIPs }
  CS_ACCOUNT_CARD_TITLE_SIZE = 12;
  CS_ACCOUNT_CARD_VALUE_SIZE = 26;
  CS_ACCOUNT_MIN_ROWS = 3;
  CS_ACCOUNT_MARKS_MS = 250;
  CS_ACCOUNT_MAX_TICKERS = 32;
  CS_ACCOUNT_NOTICE_MS = 6000;
  CS_ACCOUNT_MONO = 'Cascadia Mono';
  CS_ACCOUNT_MONO_FALLBACK = 'Consolas';
  CS_ACCOUNT_STATE: array [TsgcTraderSessionState] of string = ('Stopped',
    'Connecting', 'Authenticating', 'Syncing', 'Live', 'Degraded');

function DoVariants(const aValues: TArray<string>): TArray<Variant>;
var
  i: Integer;
begin
  SetLength(Result, Length(aValues));
  for i := 0 to High(aValues) do
    Result[i] := aValues[i];
end;

{ TsgcTraderAccountPanel }

constructor TsgcTraderAccountPanel.Create(aOwner: TComponent);
var
  vTab: TsgcTraderAccountTab;
begin
  inherited Create(aOwner);
  Title := 'Account';
  FDef := sgcUIThemeDef(utDefault);
  FTickers := TObjectDictionary<string, TTicker>.Create([doOwnsValues]);
  FInstruments := TDictionary<string, TsgcTraderInstrument>.Create;
  for vTab := Low(TsgcTraderAccountTab) to High(TsgcTraderAccountTab) do
    FRows[vTab] := TsgcTraderAccountRows.Create;
  DoBuild;
end;

destructor TsgcTraderAccountPanel.Destroy;
var
  vTab: TsgcTraderAccountTab;
begin
  DoClearTickers;
  inherited;
  for vTab := Low(TsgcTraderAccountTab) to High(TsgcTraderAccountTab) do
    FRows[vTab].Free;
  FInstruments.Free;
  FTickers.Free;
end;

procedure TsgcTraderAccountPanel.DoBuild;

  function DoNewCard(const aTitle: string): TsgcVCLKPICard;
  begin
    Result := TsgcVCLKPICard.Create(Self);
    Result.Parent := FKPIBar;
    Result.Align := alLeft;
    Result.Width := 220;
    Result.AlignWithMargins := True;
    Result.Margins.SetBounds(4, 0, 4, 0);
    // the footer text does not fit a compact card: it is the hint
    Result.ShowHint := True;
    Result.Left := FKPIBar.Width;
    Result.Title := aTitle;
    Result.Value := '';
  end;

  function DoNewLink(const aCaption: string; aClick: TNotifyEvent): TLabel;
  begin
    Result := TLabel.Create(Self);
    Result.Parent := FOrdersBar;
    Result.Align := alLeft;
    Result.AlignWithMargins := True;
    Result.Margins.SetBounds(8, 4, 8, 4);
    Result.Left := FOrdersBar.Width;
    Result.Layout := tlCenter;
    Result.Cursor := crHandPoint;
    Result.Caption := aCaption;
    Result.OnClick := aClick;
  end;

begin
  // status strip (bottom)
  FStrip := TPanel.Create(Self);
  FStrip.Parent := Self;
  FStrip.Align := alBottom;
  FStrip.Height := 26;
  FStrip.BevelOuter := bvNone;
  FStrip.ParentBackground := False;
  FBrokerBox := TLabel.Create(Self);
  FBrokerBox.Parent := FStrip;
  FBrokerBox.Align := alRight;
  FBrokerBox.AlignWithMargins := True;
  FBrokerBox.Margins.SetBounds(8, 2, 12, 2);
  FBrokerBox.Layout := tlCenter;
  FBrokerBox.Cursor := crHandPoint;
  FBrokerBox.Visible := False;
  FBrokerBox.OnClick := OnBrokerClick;
  FBrokerMenu := TPopupMenu.Create(Self);
  FStatus := TLabel.Create(Self);
  FStatus.Parent := FStrip;
  FStatus.Align := alClient;
  FStatus.AlignWithMargins := True;
  FStatus.Margins.SetBounds(8, 2, 8, 2);
  FStatus.Layout := tlCenter;
  FStatus.EllipsisPosition := epEndEllipsis;
  FStatus.Caption := 'No broker';
  // KPI cards (top)
  FKPIBar := TPanel.Create(Self);
  FKPIBar.Parent := Self;
  FKPIBar.Align := alTop;
  FKPIBar.Height := CS_ACCOUNT_CARDS_HEIGHT;
  FKPIBar.BevelOuter := bvNone;
  FKPIBar.ParentBackground := False;
  FEquity := DoNewCard('Equity');
  FPnL := DoNewCard('Unrealized PnL');
  FMargin := DoNewCard('Margin ratio');
  FFunding := DoNewCard('Funding');
  FKPILineBar := TPanel.Create(Self);
  FKPILineBar.Parent := Self;
  FKPILineBar.Align := alTop;
  FKPILineBar.Top := FKPIBar.Top + FKPIBar.Height;
  FKPILineBar.Height := CS_TRADER_ACCOUNT_KPI_LINE_HEIGHT;
  FKPILineBar.BevelOuter := bvNone;
  FKPILineBar.ParentBackground := False;
  FKPILineBar.Visible := False;
  FKPILine := TLabel.Create(Self);
  FKPILine.Parent := FKPILineBar;
  FKPILine.Align := alClient;
  FKPILine.AlignWithMargins := True;
  FKPILine.Margins.SetBounds(8, 0, 8, 0);
  FKPILine.AutoSize := False;
  FKPILine.Layout := tlCenter;
  FKPILine.EllipsisPosition := epEndEllipsis;
  FKPILine.ShowAccelChar := False;
  FKPILine.Transparent := True;
  FFunding.Visible := False;
  // tabs
  FBook := TsgcVCLNavigationNotebook.Create(Self);
  FBook.Parent := Self;
  FBook.Align := alClient;
  DoAddTab(aatPositions, 'Positions', ['symbol', 'side', 'size', 'entry',
    'mark', 'liq', 'upnl', 'upnlpct', 'lev', 'mode', CS_ACCOUNT_FIELD_ACTION],
    ['Symbol', 'Side', 'Size', 'Entry', 'Mark', 'Liq. price', 'uPnL', 'uPnL %',
    'Leverage', 'Margin', ''], [130, 60, 90, 100, 100, 100, 100, 80, 70, 80,
    70], [False, False, True, True, True, True, True, True, True,
    False, False]);
  DoAddTab(aatOrders, 'Open orders', ['symbol', 'side', 'type', 'price', 'qty',
    'filled', 'status', 'time', CS_ACCOUNT_FIELD_ACTION],
    ['Symbol', 'Side', 'Type', 'Price', 'Quantity', 'Filled', 'Status', 'Time',
    ''], [130, 60, 110, 100, 90, 90, 110, 80, 70], [False, False, False, True,
    True, True, False, False, False]);
  DoAddTab(aatHistory, 'Order history', ['symbol', 'side', 'type', 'price',
    'qty', 'filled', 'avg', 'status', 'time'], ['Symbol', 'Side', 'Type',
    'Price', 'Quantity', 'Filled', 'Avg price', 'Status', 'Time'],
    [130, 60, 110, 100, 90, 90, 100, 110, 140], [False, False, False, True,
    True, True, True, False, False]);
  DoAddTab(aatFills, 'Fills', ['time', 'symbol', 'side', 'price', 'qty', 'fee',
    'liq'], ['Time', 'Symbol', 'Side', 'Price', 'Size', 'Fee', 'Liquidation'],
    [140, 130, 60, 100, 90, 120, 90], [False, False, False, True, True,
    True, False]);
  DoAddTab(aatBalances, 'Balances', ['asset', 'total', 'free', 'locked',
    'value'], ['Asset', 'Total', 'Free', 'Locked', 'Value'],
    [90, 130, 130, 130, 130], [False, True, True, True, True]);
  // cancel all, above the open orders
  FOrdersBar := TPanel.Create(Self);
  FOrdersBar.Parent := FPages[aatOrders];
  FOrdersBar.Align := alTop;
  FOrdersBar.Height := 26;
  FOrdersBar.BevelOuter := bvNone;
  FOrdersBar.ParentBackground := False;
  FOrdersBar.Visible := False;
  FCancelSymbol := DoNewLink('Cancel all of the symbol', OnCancelSymbolClick);
  FCancelEvery := DoNewLink('Cancel all', OnCancelEveryClick);
  FBook.ActivePageIndex := 0;
  DoFitCards;
end;

procedure TsgcTraderAccountPanel.DoAddTab(aTab: TsgcTraderAccountTab;
  const aCaption: string; const aFields, aCaptions: array of string;
  const aWidths: array of Integer; const aRight: array of Boolean);
var
  i: Integer;
  oColumn: TsgcGridColumn;
  oGrid: TsgcVCLGrid;
begin
  FPages[aTab] := TsgcVCLNavigationNotebookPage.Create(Self);
  FPages[aTab].Notebook := FBook;
  FPages[aTab].Caption := aCaption;
  FEmpty[aTab] := DoNewPlaceholder(FPages[aTab], 'No broker selected');
  oGrid := TsgcVCLGrid.Create(Self);
  oGrid.Parent := FPages[aTab];
  oGrid.Align := alClient;
  oGrid.ReadOnly := True;
  oGrid.RowHeight := 22;
  oGrid.HeaderHeight := 24;
  oGrid.GridLinesV := False;
  oGrid.SelectionMode := gsmRow;
  oGrid.Visible := False;
  oGrid.OnCellClick := OnGridCellClick;
  oGrid.OnGetCellStyle := OnGridCellStyle;
  if aTab in [aatOrders, aatHistory] then
  begin
    // order status changes flash
    oGrid.FlashChanges := True;
    oGrid.FlashDuration := 400;
  end;
  SetLength(FFields[aTab], Length(aFields));
  for i := 0 to High(aFields) do
  begin
    FFields[aTab][i] := aFields[i];
    oColumn := oGrid.Columns.Add(aFields[i], aCaptions[i], gdtText);
    oColumn.Width := aWidths[i];
    if aRight[i] then
      oColumn.Alignment := gaRight
    else
      oColumn.Alignment := gaLeft;
  end;
  FGrids[aTab] := oGrid;
end;

function TsgcTraderAccountPanel.DoTabCaption
  (aTab: TsgcTraderAccountTab): string;
const
  CS_CAPTION: array [TsgcTraderAccountTab] of string = ('Positions',
    'Open orders', 'Order history', 'Fills', 'Balances');
begin
  Result := sgcTraderAccountTabCaption(CS_CAPTION[aTab], FRows[aTab].Count);
end;

function TsgcTraderAccountPanel.DoEmptyText(aTab: TsgcTraderAccountTab): string;
const
  CS_EMPTY: array [TsgcTraderAccountTab] of string = ('No open positions',
    'No open orders', 'No orders yet', 'No fills yet', 'No balances');
begin
  if FKey = '' then
    Result := 'No broker selected'
  else if not FHasAccount then
    Result := 'Waiting for the account of ' + FKey
  else
    Result := CS_EMPTY[aTab];
end;

{ broker and symbol }

function TsgcTraderAccountPanel.DoDefaultKey: string;
var
  vKeys: TArray<string>;
  i: Integer;
begin
  // the first paper broker, otherwise the first broker
  vKeys := Hub.BrokerKeys;
  for i := 0 to High(vKeys) do
    if SameText(vKeys[i], CS_SGCTRADER_HUB_PAPER) or
      vKeys[i].StartsWith(CS_SGCTRADER_HUB_PAPER + ':', True) then
      Exit(vKeys[i]);
  if Length(vKeys) > 0 then
    Result := vKeys[0]
  else
    Result := '';
end;

procedure TsgcTraderAccountPanel.DoFillBrokers;
var
  oItem: TMenuItem;
  i: Integer;
begin
  FBrokerKeys := Hub.BrokerKeys;
  if FBrokerKey = '' then
    FBrokerKey := DoDefaultKey;
  FBrokerMenu.Items.Clear;
  for i := 0 to High(FBrokerKeys) do
  begin
    oItem := TMenuItem.Create(FBrokerMenu);
    oItem.Caption := FBrokerKeys[i];
    oItem.RadioItem := True;
    oItem.Checked := FBrokerKeys[i] = FBrokerKey;
    oItem.Tag := i;
    oItem.OnClick := OnBrokerChange;
    FBrokerMenu.Items.Add(oItem);
  end;
  FBrokerBox.Caption := 'Broker ' + FBrokerKey + ' (change)';
end;

procedure TsgcTraderAccountPanel.DoSetBroker(const aKey: string);
var
  vTab: TsgcTraderAccountTab;
begin
  if aKey = FKey then
    Exit;
  DoClearTickers;
  FKey := aKey;
  FStatusVersion := 0;
  FAccountVersion := 0;
  FHasStatus := False;
  FHasAccount := False;
  FAccount := Default (TsgcTraderHubAccount);
  FInstruments.Clear;
  for vTab := Low(TsgcTraderAccountTab) to High(TsgcTraderAccountTab) do
  begin
    FRows[vTab].Clear;
    FGrids[vTab].Data.Clear;
    DoShowRows(vTab);
  end;
  FMarksDirty := True;
  DoSyncTickers;
  DoRefreshStatus;
end;

procedure TsgcTraderAccountPanel.DoResolveBroker;
var
  vLink: TsgcTraderHubLink;
  vKey: string;
begin
  if LinkColor = tlcNone then
  begin
    if not FBrokerBox.Visible then
    begin
      DoFillBrokers;
      FBrokerBox.Visible := True;
      FLinkSeen := False;
    end;
    vKey := '';
    vKey := FBrokerKey;
    DoSetBroker(vKey);
    Exit;
  end;
  FBrokerBox.Visible := False;
  vLink := Hub.GetLink(LinkColor);
  if FLinkSeen and (vLink.Version = FLinkVersion) then
    Exit;
  FLinkSeen := True;
  FLinkVersion := vLink.Version;
  vKey := vLink.BrokerKey;
  if vKey = '' then
    vKey := FKey;
  if vKey = '' then
    vKey := DoDefaultKey;
  DoSetBroker(vKey);
  if vLink.Symbol <> FSymbol then
  begin
    FSymbol := vLink.Symbol;
    DoSyncTickers;
    FMarksDirty := True;
    DoShowRows(aatOrders);
  end;
end;

function TsgcTraderAccountPanel.DoInstrument(const aSymbol: string;
  out aInstrument: TsgcTraderInstrument): Boolean;
begin
  Result := FInstruments.TryGetValue(aSymbol, aInstrument);
  if Result then
    Exit;
  Result := Hub.TryGetInstrument(FKey, aSymbol, aInstrument);
  if Result then
    FInstruments.AddOrSetValue(aSymbol, aInstrument)
  else
    aInstrument := Default (TsgcTraderInstrument);
end;

function TsgcTraderAccountPanel.DoQuote: string;
var
  vSymbol: TsgcTraderSymbol;
begin
  if TsgcTraderSymbol.TryParse(FSymbol, vSymbol) then
    Exit(vSymbol.Quote);
  if (Length(FAccount.Positions) > 0) and TsgcTraderSymbol.TryParse
    (FAccount.Positions[0].Symbol, vSymbol) then
    Exit(vSymbol.Quote);
  Result := 'USDT';
end;

{ tickers: the linked symbol, every position and every balance with a spot
  market in the quote }

procedure TsgcTraderAccountPanel.DoWantTicker(const aSymbol: string);
var
  oTicker: TTicker;
  vHandle: Integer;
begin
  if aSymbol = '' then
    Exit;
  if FTickers.TryGetValue(aSymbol, oTicker) then
  begin
    oTicker.Used := True;
    Exit;
  end;
  if FTickers.Count >= CS_ACCOUNT_MAX_TICKERS then
    Exit;
  vHandle := Hub.Subscribe(FKey, aSymbol, stTicker);
  if vHandle = 0 then
    Exit;
  oTicker := TTicker.Create;
  oTicker.Handle := vHandle;
  oTicker.Used := True;
  FTickers.Add(aSymbol, oTicker);
end;

procedure TsgcTraderAccountPanel.DoSyncTickers;
var
  oTicker: TTicker;
  vQuote, vSymbol: string;
  vInst: TsgcTraderInstrument;
  vRemove: TArray<string>;
  i: Integer;
begin
  if (Hub = nil) or (FKey = '') then
    Exit;
  for oTicker in FTickers.Values do
    oTicker.Used := False;
  DoWantTicker(FSymbol);
  for i := 0 to High(FAccount.Positions) do
    DoWantTicker(FAccount.Positions[i].Symbol);
  vQuote := DoQuote;
  for i := 0 to High(FAccount.Balances) do
    if not SameText(FAccount.Balances[i].Asset, vQuote) then
    begin
      vSymbol := UpperCase(FAccount.Balances[i].Asset) + '/' + vQuote;
      if DoInstrument(vSymbol, vInst) then
        DoWantTicker(vSymbol);
    end;
  vRemove := nil;
  for vSymbol in FTickers.Keys do
    if not FTickers[vSymbol].Used then
      vRemove := vRemove + [vSymbol];
  for i := 0 to High(vRemove) do
  begin
    Hub.Unsubscribe(FTickers[vRemove[i]].Handle);
    FTickers.Remove(vRemove[i]);
  end;
end;

procedure TsgcTraderAccountPanel.DoReleaseMarketData;
begin
  // off screen: the ticker subscriptions of the marks go; the account
  // snapshot is not market data and stays
  DoClearTickers;
end;

procedure TsgcTraderAccountPanel.DoAcquireMarketData;
begin
  // on screen again: the tickers of the account snapshot subscribe at once
  if FHasAccount then
    DoSyncTickers;
end;

procedure TsgcTraderAccountPanel.DoClearTickers;
var
  oTicker: TTicker;
begin
  if Hub <> nil then
    for oTicker in FTickers.Values do
      Hub.Unsubscribe(oTicker.Handle);
  FTickers.Clear;
end;

function TsgcTraderAccountPanel.DoMark(const aPosition
  : TsgcTraderPosition): Double;
var
  oTicker: TTicker;
begin
  Result := 0;
  if FTickers.TryGetValue(aPosition.Symbol, oTicker) then
  begin
    if oTicker.HasFunding and (oTicker.Funding.MarkPrice > 0) then
      Result := oTicker.Funding.MarkPrice
    else
      Result := oTicker.Last;
  end;
  if Result <= 0 then
    Result := aPosition.MarkPrice.ToDouble;
end;

{ rows }

procedure TsgcTraderAccountPanel.DoShowRows(aTab: TsgcTraderAccountTab);
var
  vHas: Boolean;
begin
  vHas := FRows[aTab].Count > 0;
  FPages[aTab].Caption := DoTabCaption(aTab);
  FEmpty[aTab].Caption := DoEmptyText(aTab);
  FEmpty[aTab].Visible := not vHas;
  FGrids[aTab].Visible := vHas;
  if aTab = aatOrders then
  begin
    FOrdersBar.Visible := vHas;
    FCancelSymbol.Visible := FSymbol <> '';
    FCancelSymbol.Caption := 'Cancel all ' + FSymbol;
  end;
end;

procedure TsgcTraderAccountPanel.DoApplyRows(aTab: TsgcTraderAccountTab;
  const aKeys: TArray<string>; const aRows: TArray < TArray < string >> );
var
  vSignatures: TArray<string>;
  vDiff: TsgcTraderAccountDiff;
  i: Integer;
  oGrid: TsgcVCLGrid;
begin
  SetLength(vSignatures, Length(aKeys));
  for i := 0 to High(aKeys) do
    vSignatures[i] := string.Join(#9, aRows[i]);
  vDiff := FRows[aTab].Apply(aKeys, vSignatures);
  if vDiff.IsEmpty then
    Exit;
  oGrid := FGrids[aTab];
  oGrid.Data.BeginUpdate;
  try
    for i := 0 to High(vDiff.Removed) do
      oGrid.Data.DeleteRow(vDiff.Removed[i]);
    for i := 0 to High(aKeys) do
      case vDiff.Kinds[i] of
        arkAdded:
          oGrid.Data.AppendRow(aKeys[i], DoVariants(aRows[i]));
        arkChanged:
          oGrid.Data.UpdateRow(aKeys[i], FFields[aTab], DoVariants(aRows[i]));
      end;
  finally
    oGrid.Data.EndUpdate;
  end;
  DoShowRows(aTab);
end;

procedure TsgcTraderAccountPanel.DoRefreshOrders;

  function DoOrderRow(const aOrder: TsgcTraderOrder; aHistory: Boolean)
    : TArray<string>;
  var
    vInst: TsgcTraderInstrument;
    vPrice: string;
  begin
    DoInstrument(aOrder.Symbol, vInst);
    if aOrder.OrderType in [totMarket, totStopMarket, totTakeProfitMarket] then
      vPrice := 'Market'
    else
      vPrice := sgcTraderAccountFormatDecimal(aOrder.Price, vInst.PriceTick);
    if aHistory then
      Result := [aOrder.Symbol, sgcTraderAccountSideText(aOrder.Side),
        sgcTraderAccountTypeText(aOrder.OrderType), vPrice,
        sgcTraderAccountFormatDecimal(aOrder.Qty, vInst.LotStep),
        sgcTraderAccountFormatDecimal(aOrder.FilledQty, vInst.LotStep),
        sgcTraderAccountFormatAvgPrice(aOrder.AvgFillPrice, aOrder.FilledQty,
        vInst.PriceTick), sgcTraderAccountStatusText(aOrder.Status),
        sgcTraderAccountFormatTime(aOrder.UpdateTime, True)]
    else
      Result := [aOrder.Symbol, sgcTraderAccountSideText(aOrder.Side),
        sgcTraderAccountTypeText(aOrder.OrderType), vPrice,
        sgcTraderAccountFormatDecimal(aOrder.Qty, vInst.LotStep),
        sgcTraderAccountFormatDecimal(aOrder.FilledQty, vInst.LotStep),
        sgcTraderAccountStatusText(aOrder.Status),
        sgcTraderAccountFormatTime(aOrder.CreateTime, False),
        CS_ACCOUNT_CANCEL_TEXT];
  end;

var
  vKeys: TArray<string>;
  vRows: TArray<TArray<string>>;
  i: Integer;
begin
  SetLength(vKeys, Length(FAccount.OpenOrders));
  SetLength(vRows, Length(FAccount.OpenOrders));
  for i := 0 to High(FAccount.OpenOrders) do
  begin
    vKeys[i] := sgcTraderAccountOrderKey(FAccount.OpenOrders[i]);
    vRows[i] := DoOrderRow(FAccount.OpenOrders[i], False);
  end;
  DoApplyRows(aatOrders, vKeys, vRows);
  SetLength(vKeys, Length(FAccount.History));
  SetLength(vRows, Length(FAccount.History));
  for i := 0 to High(FAccount.History) do
  begin
    vKeys[i] := sgcTraderAccountOrderKey(FAccount.History[i]);
    vRows[i] := DoOrderRow(FAccount.History[i], True);
  end;
  DoApplyRows(aatHistory, vKeys, vRows);
end;

procedure TsgcTraderAccountPanel.DoRefreshFills;
var
  vKeys: TArray<string>;
  vRows: TArray<TArray<string>>;
  vInst: TsgcTraderInstrument;
  vFill: TsgcTraderFill;
  vLiq: string;
  i: Integer;
begin
  SetLength(vKeys, Length(FAccount.Fills));
  SetLength(vRows, Length(FAccount.Fills));
  for i := 0 to High(FAccount.Fills) do
  begin
    vFill := FAccount.Fills[i];
    DoInstrument(vFill.Symbol, vInst);
    if sgcTraderAccountIsLiquidation(vFill) then
      vLiq := 'Yes'
    else
      vLiq := '';
    vKeys[i] := sgcTraderAccountFillKey(vFill);
    vRows[i] := [sgcTraderAccountFormatTime(vFill.Time, True), vFill.Symbol,
      sgcTraderAccountSideText(vFill.Side),
      sgcTraderAccountFormatDecimal(vFill.Price, vInst.PriceTick),
      sgcTraderAccountFormatDecimal(vFill.Qty, vInst.LotStep),
      Trim(vFill.Fee.ToString + ' ' + vFill.FeeAsset), vLiq];
  end;
  DoApplyRows(aatFills, vKeys, vRows);
end;

procedure TsgcTraderAccountPanel.DoRefreshMarks;
var
  vKeys: TArray<string>;
  vRows: TArray<TArray<string>>;
  vPrices: TArray<Double>;
  vInst: TsgcTraderInstrument;
  vPos: TsgcTraderPosition;
  vBalance: TsgcTraderBalance;
  vQuote, vPnLText, vPctText, vValue: string;
  vQty, vEntry, vMark, vPnL, vPct, vTotalPnL, vUsed, vEquity, vRatio,
    vTotal: Double;
  vPerps: Integer;
  oTicker: TTicker;
  i: Integer;
begin
  vQuote := DoQuote;
  vTotalPnL := 0;
  vUsed := 0;
  vPerps := 0;
  // positions
  SetLength(vKeys, Length(FAccount.Positions));
  SetLength(vRows, Length(FAccount.Positions));
  for i := 0 to High(FAccount.Positions) do
  begin
    vPos := FAccount.Positions[i];
    DoInstrument(vPos.Symbol, vInst);
    vQty := vPos.Qty.ToDouble;
    vEntry := vPos.EntryPrice.ToDouble;
    vMark := DoMark(vPos);
    vPnLText := '';
    vPctText := '';
    if sgcTraderAccountKindOf(vPos.Symbol) = tmkLinearPerp then
    begin
      Inc(vPerps);
      if not sgcTraderAccountUPnL(tmkLinearPerp, vQty, vEntry, vMark,
        vInst.ContractSize.ToDouble, vPnL) then
        vPnL := vPos.UnrealizedPnL;
      vTotalPnL := vTotalPnL + vPnL;
      vPnLText := sgcTraderAccountFormatPnL(vPnL, 2);
      if sgcTraderAccountUPnLPct(vPnL, vQty, vEntry,
        vInst.ContractSize.ToDouble, vPos.Leverage, vPct) then
        vPctText := sgcTraderAccountFormatPct(vPct);
      if vPos.Margin > 0 then
        vUsed := vUsed + vPos.Margin
      else if vPos.Leverage > 0 then
        vUsed := vUsed + Abs(vQty) * vMark / vPos.Leverage;
    end;
    vKeys[i] := sgcTraderAccountPositionKey(vPos);
    vRows[i] := [vPos.Symbol, sgcTraderAccountPositionSide(vPos.Qty),
      sgcTraderAccountFormatDecimal(vPos.Qty.Abs, vInst.LotStep),
      sgcTraderAccountFormatDecimal(vPos.EntryPrice, vInst.PriceTick),
      sgcTraderAccountFormatPrice(vMark, vInst.PriceTick),
      sgcTraderAccountFormatPrice(vPos.LiquidationPrice.ToDouble,
      vInst.PriceTick), vPnLText, vPctText,
      sgcTraderAccountLeverageText(vPos.Leverage),
      sgcTraderEnumToStr(vPos.MarginMode), 'Close'];
  end;
  DoApplyRows(aatPositions, vKeys, vRows);
  // balances, valued in the quote where a ticker exists
  SetLength(vKeys, Length(FAccount.Balances));
  SetLength(vRows, Length(FAccount.Balances));
  SetLength(vPrices, Length(FAccount.Balances));
  for i := 0 to High(FAccount.Balances) do
  begin
    vBalance := FAccount.Balances[i];
    vPrices[i] := 0;
    if FTickers.TryGetValue(UpperCase(vBalance.Asset) + '/' + vQuote, oTicker)
    then
      vPrices[i] := oTicker.Last;
    vTotal := vBalance.Free.ToDouble + vBalance.Locked.ToDouble;
    if SameText(vBalance.Asset, vQuote) then
      vValue := sgcTraderAccountFormatMoney(vTotal, 2)
    else if vPrices[i] > 0 then
      vValue := sgcTraderAccountFormatMoney(vTotal * vPrices[i], 2)
    else
      vValue := '';
    vKeys[i] := sgcTraderAccountBalanceKey(vBalance);
    vRows[i] := [UpperCase(vBalance.Asset), vBalance.Free.Add(vBalance.Locked)
      .ToString, vBalance.Free.ToString, vBalance.Locked.ToString, vValue];
  end;
  DoApplyRows(aatBalances, vKeys, vRows);
  // KPI cards
  if not FHasAccount then
  begin
    FEquity.Value := '--';
    FEquity.Hint := 'Waiting for the account';
    FPnL.Value := '--';
    FPnL.Hint := '';
    FMargin.Value := '--';
    FMargin.Hint := '';
    Exit;
  end;
  vEquity := sgcTraderAccountEquity(FAccount.Balances, vPrices, vQuote,
    vTotalPnL);
  FEquity.Value := sgcTraderAccountFormatMoney(vEquity, 2) + ' ' + vQuote;
  FEquity.Hint := 'Balances and uPnL in ' + vQuote;
  if vPerps = 0 then
  begin
    FPnL.Value := sgcTraderAccountFormatPnL(0, 2) + ' ' + vQuote;
    FPnL.Trend := ktNone;
    FPnL.Hint := 'No perpetual positions';
    FMargin.Value := sgcTraderAccountFormatPct(0);
    FMargin.Hint := 'No perpetual positions';
    Exit;
  end;
  FPnL.Value := sgcTraderAccountFormatPnL(vTotalPnL, 2) + ' ' + vQuote;
  if vTotalPnL > 0 then
  begin
    FPnL.Trend := ktUp;
    FPnL.AccentColor := CS_ACCOUNT_UP;
  end
  else if vTotalPnL < 0 then
  begin
    FPnL.Trend := ktDown;
    FPnL.AccentColor := CS_ACCOUNT_DOWN;
  end
  else
    FPnL.Trend := ktNeutral;
  FPnL.Hint := Format('%d perpetual position(s)', [vPerps]);
  if sgcTraderAccountMarginRatio(vUsed, vEquity, vRatio) then
    FMargin.Value := FormatFloat('0.00', vRatio,
      TFormatSettings.Invariant) + '%'
  else
    FMargin.Value := 'n/a';
  FMargin.Hint := 'Used margin of equity';
end;

procedure TsgcTraderAccountPanel.DoRefreshFunding;
var
  oTicker: TTicker;
  vSymbol: string;
  vFunding: TsgcTraderFunding;
  vHas: Boolean;
  i: Integer;
begin
  // the linked perpetual, otherwise the first perpetual position
  vSymbol := '';
  if sgcTraderAccountKindOf(FSymbol) = tmkLinearPerp then
    vSymbol := FSymbol
  else
    for i := 0 to High(FAccount.Positions) do
      if sgcTraderAccountKindOf(FAccount.Positions[i].Symbol) = tmkLinearPerp
      then
      begin
        vSymbol := FAccount.Positions[i].Symbol;
        Break;
      end;
  FFunding.Visible := vSymbol <> '';
  if vSymbol = '' then
    Exit;
  vHas := False;
  vFunding := Default (TsgcTraderFunding);
  if FTickers.TryGetValue(vSymbol, oTicker) and oTicker.HasFunding then
  begin
    vFunding := oTicker.Funding;
    vHas := True;
  end;
  if not vHas then
    for i := 0 to High(FAccount.Funding) do
      if FAccount.Funding[i].Symbol = vSymbol then
      begin
        vFunding := FAccount.Funding[i];
        vHas := True;
        Break;
      end;
  if vSymbol <> FFundingSymbol then
  begin
    FFundingSymbol := vSymbol;
    FFunding.Title := 'Funding ' + vSymbol;
  end;
  if vHas and (vFunding.NextTime > 0) then
  begin
    FFunding.Value := sgcTraderAccountFundingCountdown(vFunding.NextTime,
      sgcTraderUtcNowMs);
    FFunding.Hint := 'Rate ' + sgcTraderAccountFundingRate(vFunding.Rate) +
      ', at ' + sgcTraderAccountFormatTime(vFunding.NextTime, False);
  end
  else
  begin
    FFunding.Value := '--:--:--';
    FFunding.Hint := 'Waiting for the funding data';
  end;
end;

procedure TsgcTraderAccountPanel.DoRefreshStatus;
var
  vText: string;
  vColor: TsgcUIColor;
begin
  vColor := FDef.TextMuted;
  if FKey = '' then
    vText := 'No broker'
  else if not FHasStatus then
    vText := FKey + ': waiting for the broker status'
  else if FHubStatus.TradingLocked then
  begin
    vText := FKey + ': trading locked by the kill switch, new orders are ' +
      'refused until the lock is released';
    vColor := CS_ACCOUNT_DOWN;
  end
  else if FHubStatus.State <> tssLive then
  begin
    vText := FKey + ': ' + CS_ACCOUNT_STATE[FHubStatus.State];
    if FHubStatus.BlockReason <> '' then
      vText := vText + '. ' + FHubStatus.BlockReason;
    vColor := CS_ACCOUNT_WARN;
  end
  else
  begin
    vText := FKey + ': Live';
    if FHubStatus.LatencyMs > 0 then
      vText := vText + Format(', %d ms', [Round(FHubStatus.LatencyMs)]);
    if not FHubStatus.TradingAllowed then
    begin
      vText := vText + ', trading not allowed';
      if FHubStatus.BlockReason <> '' then
        vText := vText + ': ' + FHubStatus.BlockReason;
      vColor := CS_ACCOUNT_WARN;
    end;
  end;
  if (FNotice <> '') and (FNowMs < FNoticeUntil) then
  begin
    vText := vText + '   |   ' + FNotice;
    vColor := CS_ACCOUNT_WARN;
  end;
  FStatus.Caption := vText;
  FStatus.Font.Color := sgcUIColorToVCL(vColor);
end;

{ commands }

procedure TsgcTraderAccountPanel.DoResult(const aWhat: string;
  const aResult: TsgcTraderHubResult);
begin
  if aResult.Accepted then
    FNotice := ''
  else
  begin
    FNotice := aWhat + ' refused';
    if aResult.Reason <> '' then
      FNotice := FNotice + ': ' + aResult.Reason;
  end;
  FNoticeUntil := FNowMs + CS_ACCOUNT_NOTICE_MS;
  DoRefreshStatus;
end;

function TsgcTraderAccountPanel.DoConfirm(const aTitle, aText: string): Boolean;
var
  oDialog: TsgcVCLTaskDialog;
begin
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

procedure TsgcTraderAccountPanel.DoClosePosition(const aSymbol: string);
var
  vResult: TsgcTraderHubResult;
begin
  vResult := Hub.ClosePosition(FKey, aSymbol, False);
  if vResult.Refusal = hrConfirm then
  begin
    if not DoConfirm('Close the ' + aSymbol + ' position?',
      vResult.Reason + sLineBreak + sLineBreak +
      'A reduce only market order closes the whole position.') then
      Exit;
    vResult := Hub.ClosePosition(FKey, aSymbol, True);
  end;
  DoResult('Close ' + aSymbol, vResult);
end;

procedure TsgcTraderAccountPanel.DoCancelOrder(aGrid: TsgcVCLGrid;
  aRow: Integer; const aClientOrderId: string);
var
  vText: string;
begin
  // side, quantity, symbol, type and price of the row
  vText := aGrid.Data.CellText[aRow, 1] + ' ' + aGrid.Data.CellText[aRow, 4] +
    ' ' + aGrid.Data.CellText[aRow, 0] + ' ' +
    LowerCase(aGrid.Data.CellText[aRow, 2]) + ' ' + aGrid.Data.CellText
    [aRow, 3];
  if DoConfirm('Cancel the order?', vText + ' on ' + FKey + ' is canceled.')
  then
    DoResult('Cancel', Hub.CancelOrder(FKey, aClientOrderId));
end;

procedure TsgcTraderAccountPanel.DoFitCards;
var
  vFixed, vCards, vLine, vFont: Integer;
  vView: TsgcTraderAccountKPIView;
  vScale: Double;
  oCanvas: TsgcUICanvas_Raster;
begin
  if (FKPIBar = nil) or (FKPILineBar = nil) or (FStrip = nil) or
    (FOrdersBar = nil) then
    Exit;
  // device pixels at the scale the cards and grids paint with (the form
  // zoom included): the grid sizes and the tab strip are DIPs
  vScale := sgcUIVCLZoomedPPI(FEquity) / 96;
  // the line heights of the card fonts, measured as the card measures them
  if FCardValueLine <= 0 then
  begin
    oCanvas := TsgcUICanvas_Raster.Create(1, 1);
    try
      FCardTitleLine := oCanvas.LineHeight
        (sgcUIFontStyle(CS_ACCOUNT_CARD_TITLE_SIZE, 0));
      FCardValueLine := oCanvas.LineHeight
        (sgcUIFontStyle(CS_ACCOUNT_CARD_VALUE_SIZE, 0, True));
    finally
      oCanvas.Free;
    end;
  end;
  if (FCardTitleLine > 0) and (FCardValueLine > 0) then
    vCards := sgcTraderAccountCardHeight(FCardTitleLine, FCardValueLine, vScale)
  else
    vCards := Round(CS_ACCOUNT_CARDS_HEIGHT * vScale);
  if FKPIBar.Height <> vCards then
    FKPIBar.Height := vCards;
  // the cards give way to the rows when the dock is short
  vFixed := FStrip.Height + FOrdersBar.Height +
    Round((CS_ACCOUNT_TABS_HEIGHT + FGrids[aatOrders].HeaderHeight) * vScale);
  vView := sgcTraderAccountKPIView(ClientHeight, vCards, vFixed,
    Round(FGrids[aatOrders].RowHeight * vScale), CS_ACCOUNT_MIN_ROWS);
  // ... to one line of the same values
  vLine := sgcTraderAccountKPILineHeight(vScale);
  if FKPILineBar.Height <> vLine then
    FKPILineBar.Height := vLine;
  vFont := -Round(CS_TRADER_ACCOUNT_KPI_LINE_FONT * vScale);
  if FKPILine.Font.Height <> vFont then
    FKPILine.Font.Height := vFont;
  FKPIBar.Visible := vView = akvCards;
  FKPILineBar.Visible := vView = akvLine;
  DoUpdateKPILine;
end;

procedure TsgcTraderAccountPanel.DoUpdateKPILine;
var
  vText: string;
begin
  if (FKPILine = nil) or not FKPILineBar.Visible then
    Exit;
  if FFunding.Visible then
    vText := sgcTraderAccountKPILineText(['Equity', 'uPnL', 'Margin ratio',
      FFunding.Title], [FEquity.Value, FPnL.Value, FMargin.Value,
      FFunding.Value])
  else
    vText := sgcTraderAccountKPILineText(['Equity', 'uPnL', 'Margin ratio'],
      [FEquity.Value, FPnL.Value, FMargin.Value]);
  if FKPILine.Caption <> vText then
    FKPILine.Caption := vText;
end;

procedure TsgcTraderAccountPanel.Resize;
begin
  inherited;
  DoFitCards;
end;

procedure TsgcTraderAccountPanel.OnBrokerChange(Sender: TObject);
var
  vIndex: Integer;
begin
  vIndex := (Sender as TMenuItem).Tag;
  if (vIndex < 0) or (vIndex > High(FBrokerKeys)) then
    Exit;
  FBrokerKey := FBrokerKeys[vIndex];
  DoFillBrokers;
  DoSetBroker(FBrokerKey);
end;

procedure TsgcTraderAccountPanel.OnBrokerClick(Sender: TObject);
var
  vPoint: TPoint;
begin
  vPoint := FBrokerBox.ClientToScreen(Point(0, FBrokerBox.Height));
  FBrokerMenu.Popup(vPoint.X, vPoint.Y);
end;

procedure TsgcTraderAccountPanel.OnCancelSymbolClick(Sender: TObject);
begin
  if (Hub = nil) or (FSymbol = '') then
    Exit;
  if DoConfirm('Cancel all ' + FSymbol + ' orders?', 'Every open order of ' +
    FSymbol + ' on ' + FKey + ' is canceled.') then
    DoResult('Cancel all ' + FSymbol, Hub.CancelAll(FKey, FSymbol));
end;

procedure TsgcTraderAccountPanel.OnCancelEveryClick(Sender: TObject);
begin
  if Hub = nil then
    Exit;
  if DoConfirm('Cancel all orders?', 'Every open order of every symbol on ' +
    FKey + ' is canceled.') then
    DoResult('Cancel all', Hub.CancelAll(FKey, ''));
end;

procedure TsgcTraderAccountPanel.OnGridCellClick(Sender: TObject;
  aRow, aCol: Integer);
var
  oGrid: TsgcVCLGrid;
  vStore: Integer;
  vKey: string;
begin
  oGrid := Sender as TsgcVCLGrid;
  if (Hub = nil) or (aCol < 0) or (aCol >= oGrid.Columns.Count) or
    (oGrid.Columns[aCol].FieldName <> CS_ACCOUNT_FIELD_ACTION) then
    Exit;
  vStore := oGrid.Data.ViewRow(aRow);
  if vStore < 0 then
    Exit;
  vKey := oGrid.Data.StoreKeyOf(vStore);
  if oGrid = FGrids[aatPositions] then
    DoClosePosition(vKey)
  else if oGrid = FGrids[aatOrders] then
    DoCancelOrder(oGrid, aRow, vKey);
end;

procedure TsgcTraderAccountPanel.OnGridCellStyle(Sender: TObject;
  aRow, aCol: Integer; var aBack, aFore: TsgcUIColor; var aBold: Boolean);
var
  oGrid: TsgcVCLGrid;
  vTab: TsgcTraderAccountTab;
  vField, vText: string;
begin
  // the sender is the renderer of the grid (sgcGrid_Render), not the grid:
  // a cast raised on every row cell and the grid painted nothing
  oGrid := nil;
  for vTab := Low(TsgcTraderAccountTab) to High(TsgcTraderAccountTab) do
    if (Sender = FGrids[vTab]) or (Sender = FGrids[vTab].Renderer) then
    begin
      oGrid := FGrids[vTab];
      Break;
    end;
  if (oGrid = nil) or (aCol < 0) or (aCol >= oGrid.Columns.Count) then
    Exit;
  vField := oGrid.Columns[aCol].FieldName;
  if vField = CS_ACCOUNT_FIELD_ACTION then
  begin
    aFore := FDef.Accent;
    aBold := True;
    Exit;
  end;
  if (vField <> 'side') and (vField <> 'upnl') and (vField <> 'upnlpct') and
    (vField <> 'liq') and (vField <> 'status') then
    Exit;
  vText := oGrid.Data.CellText[aRow, aCol];
  if vText = '' then
    Exit;
  if (vText = 'Buy') or (vText = 'Long') or (vText[1] = '+') or
    (vText = 'Filled') then
    aFore := CS_ACCOUNT_UP
  else if (vText = 'Sell') or (vText = 'Short') or (vText[1] = '-') or
    (vText = 'Rejected') or (vText = 'Yes') then
    aFore := CS_ACCOUNT_DOWN;
end;

{ frame }

procedure TsgcTraderAccountPanel.FrameTick(aNowMs: Int64);
var
  vStatus: TsgcTraderHubStatus;
  vAccount: TsgcTraderHubAccount;
  vTicker: TsgcTraderHubTicker;
  oTicker: TTicker;
  vSecond: Int64;
begin
  if Hub = nil then
    Exit;
  FNowMs := aNowMs;
  DoResolveBroker;
  if FKey = '' then
    Exit;
  if Hub.TryReadStatus(FKey, FStatusVersion, vStatus) then
  begin
    FHubStatus := vStatus;
    FHasStatus := True;
    DoRefreshStatus;
  end;
  if Hub.TryReadAccount(FKey, FAccountVersion, vAccount) then
  begin
    FAccount := vAccount;
    if not FHasAccount then
    begin
      FHasAccount := True;
      DoShowRows(aatPositions);
      DoShowRows(aatOrders);
      DoShowRows(aatHistory);
      DoShowRows(aatFills);
      DoShowRows(aatBalances);
    end;
    DoSyncTickers;
    DoRefreshOrders;
    DoRefreshFills;
    FMarksDirty := True;
  end;
  for oTicker in FTickers.Values do
    if Hub.TryReadTicker(oTicker.Handle, oTicker.Version, vTicker) then
    begin
      oTicker.Last := vTicker.Ticker.Last;
      oTicker.HasFunding := vTicker.HasFunding;
      oTicker.Funding := vTicker.Funding;
      FMarksDirty := True;
    end;
  // uPnL, balances and the cards at most 4 times per second
  if FMarksDirty and (aNowMs - FLastMarksMs >= CS_ACCOUNT_MARKS_MS) then
  begin
    FMarksDirty := False;
    FLastMarksMs := aNowMs;
    DoRefreshMarks;
    DoRefreshFunding;
    DoUpdateKPILine;
  end;
  vSecond := aNowMs div 1000;
  if vSecond <> FLastSecond then
  begin
    FLastSecond := vSecond;
    if FFunding.Visible then
    begin
      DoRefreshFunding;
      DoUpdateKPILine;
    end;
    if (FNotice <> '') and (aNowMs >= FNoticeUntil) then
    begin
      FNotice := '';
      DoRefreshStatus;
    end;
  end;
end;

procedure TsgcTraderAccountPanel.ApplyTheme(aTheme: TsgcUITheme);
var
  vTab: TsgcTraderAccountTab;
  vBack, vSurface: TColor;
begin
  inherited;
  FDef := sgcUIThemeDef(aTheme);
  vBack := sgcUIColorToVCL(FDef.Background);
  vSurface := sgcUIColorToVCL(FDef.Surface);
  FKPIBar.Color := vBack;
  FKPILineBar.Color := vBack;
  FKPILine.Font.Color := sgcUIColorToVCL(FDef.Text);
  if Screen.Fonts.IndexOf(CS_ACCOUNT_MONO) >= 0 then
    FKPILine.Font.Name := CS_ACCOUNT_MONO
  else
    FKPILine.Font.Name := CS_ACCOUNT_MONO_FALLBACK;
  FStrip.Color := vSurface;
  FOrdersBar.Color := vBack;
  FBrokerBox.Font.Color := sgcUIColorToVCL(FDef.Accent);
  FEquity.Theme := aTheme;
  FPnL.Theme := aTheme;
  FMargin.Theme := aTheme;
  FFunding.Theme := aTheme;
  FCancelSymbol.Font.Color := sgcUIColorToVCL(FDef.Accent);
  FCancelEvery.Font.Color := sgcUIColorToVCL(CS_ACCOUNT_DOWN);
  if Screen.Fonts.IndexOf(CS_ACCOUNT_MONO) >= 0 then
    FStatus.Font.Name := CS_ACCOUNT_MONO
  else
    FStatus.Font.Name := CS_ACCOUNT_MONO_FALLBACK;
  for vTab := Low(TsgcTraderAccountTab) to High(TsgcTraderAccountTab) do
    FGrids[vTab].Theme := aTheme;
  FBook.Invalidate;
  DoRefreshStatus;
end;

end.
