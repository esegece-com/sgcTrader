{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Trades;

{$I sgcVer.inc}
{ the trades tape: a virtual TsgcVCLGrid over a bounded tape (newest on top)
  fed once per frame from Hub.TryReadTrades of the linked symbol. Only the
  trades not on the tape yet are added (see sgcTrader_UI_Trades_Logic for the
  dedupe). Price in green for a buy taker, red for a sell taker; large trades
  in bold on a subtle background. }

interface

uses
  System.SysUtils, System.Classes, System.Variants, Vcl.Controls, Vcl.StdCtrls,
  Vcl.Forms,
  // sgc
  sgcUICore_Canvas, sgcUICore_Theme, sgcUICore_Theme_VCL, sgcGrid_Columns,
  sgcGrid_VCL,
  sgcTrader_Types, sgcTrader_Broker, sgcTrader_Hub, sgcTrader_UI_Panel,
  sgcTrader_UI_Trades_Logic, sgcTrader_UI_Main_Logic;

type
  { the trades tape of a symbol }
  TsgcTraderTradesPanel = class(TsgcTraderPanel)
  private
    FGrid: TsgcVCLGrid;
    FHeader: TLabel;
    FEmpty: TLabel;
    FTape: TsgcTraderTape;
    FBrokerKey: string;
    FSymbol: string;
    FHandle: Integer;
    FTradesVersion: Int64;
    FStatusVersion: Int64;
    FLinkVersion: Int64;
    FOwnSymbol: Boolean;
    FActiveVersion: Int64;
    FStatusText: string;
    FHasInstrument: Boolean;
    FPriceDecimals: Integer;
    FQtyDecimals: Integer;
    FShowMs: Boolean;
    FColors: TsgcTraderMoveColors;
    FBack: TsgcUIColor;
    procedure DoSubscribe(const aBrokerKey, aSymbol: string);
    procedure DoUnsubscribe;
    procedure DoCheckLink;
    procedure DoCheckStatus;
    procedure DoUpdateHeader;
    procedure DoUpdateView;
    procedure GridGetValue(Sender: TObject; aRow, aCol: Integer;
      var aValue: Variant);
    procedure GridGetCellStyle(Sender: TObject; aRow, aCol: Integer;
      var aBack, aFore: TsgcUIColor; var aBold: Boolean);
  public
    constructor Create(aOwner: TComponent); override;
    destructor Destroy; override;
    procedure FrameTick(aNowMs: Int64); override;
    function IsLatencySensitive: Boolean; override;
    procedure DoReleaseMarketData; override;
    procedure DoAcquireMarketData; override;
    procedure ApplyTheme(aTheme: TsgcUITheme); override;
    { the time column with milliseconds }
    property ShowMs: Boolean read FShowMs write FShowMs;
  end;

  { the first paper broker of the hub, else its first broker, '' without any }
function sgcTraderDefaultBrokerKey(aHub: TsgcTraderHub): string;

implementation

{$R *.dfm}

const
  CS_COL_TIME = 0;
  CS_COL_PRICE = 1;
  CS_COL_SIZE = 2;

function sgcTraderDefaultBrokerKey(aHub: TsgcTraderHub): string;
var
  vKeys: TArray<string>;
  i: Integer;
begin
  Result := '';
  if aHub = nil then
    Exit;
  vKeys := aHub.BrokerKeys;
  for i := 0 to High(vKeys) do
    if vKeys[i].StartsWith(CS_SGCTRADER_HUB_PAPER + ':', True) then
      Exit(vKeys[i]);
  if Length(vKeys) > 0 then
    Result := vKeys[0];
end;

constructor TsgcTraderTradesPanel.Create(aOwner: TComponent);
var
  oCol: TsgcGridColumn;
begin
  inherited Create(aOwner);
  FActiveVersion := -1;
  Title := 'Trades';
  FTape := TsgcTraderTape.Create;
  FPriceDecimals := -1;
  FQtyDecimals := -1;
  FColors := sgcTraderMoveColors(True);
  FBack := CS_UI_DARK_BACKGROUND;
  FHeader := TLabel.Create(Self);
  FHeader.Parent := Self;
  FHeader.Align := alTop;
  FHeader.AutoSize := False;
  FHeader.Height := 22;
  FHeader.Layout := tlCenter;
  FHeader.Transparent := True;
  FHeader.AlignWithMargins := True;
  FHeader.Margins.SetBounds(8, 0, 8, 0);
  FGrid := TsgcVCLGrid.Create(Self);
  FGrid.Parent := Self;
  FGrid.Align := alClient;
  FGrid.Visible := False;
  FGrid.RowHeight := 20;
  FGrid.HeaderHeight := 22;
  FGrid.GridLinesH := False;
  FGrid.GridLinesV := False;
  oCol := FGrid.Columns.Add('time', 'Time', gdtText);
  oCol.Width := 90;
  oCol := FGrid.Columns.Add('price', 'Price', gdtText);
  oCol.Width := 100;
  oCol.Alignment := gaRight;
  oCol := FGrid.Columns.Add('size', 'Size', gdtText);
  oCol.Width := 90;
  oCol.Alignment := gaRight;
  FGrid.AutoFitColumns := True;
  FGrid.Data.Virtual := True;
  FGrid.Data.VirtualRowCount := 0;
  FGrid.Data.OnGetValue := GridGetValue;
  FGrid.OnGetCellStyle := GridGetCellStyle;
  FEmpty := DoNewPlaceholder(Self, 'No trades yet');
  DoUpdateHeader;
end;

destructor TsgcTraderTradesPanel.Destroy;
begin
  DoUnsubscribe;
  inherited;
  FTape.Free;
end;

procedure TsgcTraderTradesPanel.DoUnsubscribe;
begin
  if (FHandle <> 0) and (Hub <> nil) then
    Hub.Unsubscribe(FHandle);
  FHandle := 0;
end;

procedure TsgcTraderTradesPanel.DoSubscribe(const aBrokerKey, aSymbol: string);
begin
  if SameText(aBrokerKey, FBrokerKey) and (aSymbol = FSymbol) and (FHandle <> 0)
  then
    Exit;
  DoUnsubscribe;
  if not SameText(aBrokerKey, FBrokerKey) then
  begin
    FStatusVersion := 0;
    FStatusText := '';
  end;
  FBrokerKey := aBrokerKey;
  FSymbol := aSymbol;
  FTradesVersion := 0;
  FHasInstrument := False;
  FPriceDecimals := -1;
  FQtyDecimals := -1;
  FTape.Clear;
  FHandle := Hub.Subscribe(FBrokerKey, FSymbol, stTrades);
  DoUpdateView;
  DoUpdateHeader;
end;

procedure TsgcTraderTradesPanel.DoCheckLink;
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
        DoSubscribe(vLink.BrokerKey, vLink.Symbol);
      end;
    end;
  end;
  // tlcNone, or no symbol in the group yet: the active broker and its
  // default symbol, again when the active broker changes
  if not FOwnSymbol and (Hub.ActiveBrokerVersion <> FActiveVersion) and
    sgcTraderPanelDefaultSource(Hub, vKey, vSymbol) then
  begin
    FActiveVersion := Hub.ActiveBrokerVersion;
    DoSubscribe(vKey, vSymbol);
  end;
end;

procedure TsgcTraderTradesPanel.DoCheckStatus;
var
  vStatus: TsgcTraderHubStatus;
  vText: string;
begin
  if FBrokerKey = '' then
    Exit;
  if not Hub.TryReadStatus(FBrokerKey, FStatusVersion, vStatus) then
    Exit;
  if vStatus.MarketDataLive then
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

procedure TsgcTraderTradesPanel.DoUpdateHeader;
var
  vText: string;
begin
  if FSymbol = '' then
    vText := 'No symbol'
  else
    vText := FSymbol + '  (' + FBrokerKey + ')';
  if FStatusText <> '' then
    vText := vText + '   ' + FStatusText;
  FHeader.Caption := vText;
end;

procedure TsgcTraderTradesPanel.DoUpdateView;
var
  vHasRows: Boolean;
begin
  vHasRows := FTape.Count > 0;
  if FGrid.Data.VirtualRowCount <> FTape.Count then
    FGrid.Data.VirtualRowCount := FTape.Count;
  FGrid.Data.InvalidateView;
  FGrid.Invalidate;
  if FGrid.Visible <> vHasRows then
  begin
    FGrid.Visible := vHasRows;
    FEmpty.Visible := not vHasRows;
  end;
end;

procedure TsgcTraderTradesPanel.FrameTick(aNowMs: Int64);
var
  vTrades: TsgcTraderHubTrades;
  vInstrument: TsgcTraderInstrument;
begin
  if Hub = nil then
    Exit;
  DoCheckLink;
  DoCheckStatus;
  if FHandle = 0 then
    Exit;
  if not FHasInstrument and Hub.TryGetInstrument(FBrokerKey, FSymbol,
    vInstrument) then
  begin
    FHasInstrument := True;
    FPriceDecimals := sgcTraderStepDecimals(vInstrument.PriceTick);
    FQtyDecimals := sgcTraderStepDecimals(vInstrument.LotStep);
    if FTape.Count > 0 then
      FGrid.Invalidate;
  end;
  if Hub.TryReadTrades(FHandle, FTradesVersion, vTrades) and
    (FTape.Merge(vTrades.Trades) > 0) then
    DoUpdateView;
end;

function TsgcTraderTradesPanel.IsLatencySensitive: Boolean;
begin
  Result := True;
end;

procedure TsgcTraderTradesPanel.DoReleaseMarketData;
begin
  // off screen: the subscription and the tape go, the target stays
  DoUnsubscribe;
  FTradesVersion := 0;
  FTape.Clear;
  DoUpdateView;
end;

procedure TsgcTraderTradesPanel.DoAcquireMarketData;
var
  vKey, vSymbol: string;
begin
  // on screen again: subscribe at once, the placeholder until the first read
  vKey := FBrokerKey;
  vSymbol := FSymbol;
  if (Hub <> nil) and (FHandle = 0) and (vKey <> '') and (vSymbol <> '') then
    DoSubscribe(vKey, vSymbol);
end;

procedure TsgcTraderTradesPanel.GridGetValue(Sender: TObject;
  aRow, aCol: Integer; var aValue: Variant);
var
  vRow: TsgcTraderTapeRow;
begin
  if (aRow < 0) or (aRow >= FTape.Count) then
    Exit;
  vRow := FTape[aRow];
  case aCol of
    CS_COL_TIME:
      aValue := sgcTraderTapeTime(vRow.Time, FShowMs);
    CS_COL_PRICE:
      aValue := sgcTraderDecimalText(vRow.Price, FPriceDecimals);
    CS_COL_SIZE:
      aValue := sgcTraderDecimalText(vRow.Qty, FQtyDecimals);
  end;
end;

procedure TsgcTraderTradesPanel.GridGetCellStyle(Sender: TObject;
  aRow, aCol: Integer; var aBack, aFore: TsgcUIColor; var aBold: Boolean);
var
  vRow: TsgcTraderTapeRow;
  vColor: TsgcUIColor;
begin
  if (aRow < 0) or (aRow >= FTape.Count) then
    Exit;
  vRow := FTape[aRow];
  if vRow.Side = tsBuy then
    vColor := FColors.Up
  else
    vColor := FColors.Down;
  if aCol = CS_COL_PRICE then
    aFore := vColor;
  if vRow.Large then
  begin
    aBold := True;
    aBack := sgcTraderBlend(FBack, vColor, 0.16);
  end;
end;

procedure TsgcTraderTradesPanel.ApplyTheme(aTheme: TsgcUITheme);
var
  vDef: TsgcUIThemeDef;
begin
  inherited;
  vDef := sgcUIThemeDef(aTheme);
  FBack := vDef.Background;
  FColors := sgcTraderMoveColors(sgcTraderIsDarkColor(FBack));
  FGrid.Theme := aTheme;
  FHeader.Font.Color := sgcUIColorToVCL(vDef.TextMuted);
  FGrid.Invalidate;
end;

end.
