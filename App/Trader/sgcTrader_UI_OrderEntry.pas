{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_OrderEntry;

{$I sgcVer.inc}
// The order ticket of the linked (broker, symbol); with tlcNone the panel
// keeps its own symbol, the active broker and its default pair. Side
// tabs, order type, price and stop price stepping by the tick (the limit
// price follows the best bid of a buy or the ask of a sell, or the Bid, Mid
// and Ask quick fill, until the user edits it), quantity
// stepping by the lot (base or quote), 25/50/75/100% presets of the free
// balance, time in force, post only, reduce only and, on perpetuals,
// leverage and margin mode. The preview line and every quantity rule live in
// sgcTrader_UI_OrderEntry_Logic. Orders go through TsgcTraderHub.PlaceOrder:
// hrConfirm asks the user, refusals and acceptances show inline; an accepted
// order also raises a toast (fills and rejections come from the hub notices).

interface

uses
  Winapi.Windows, Winapi.Messages, System.SysUtils, System.StrUtils,
  System.Classes, System.Math, System.UITypes, Vcl.Graphics, Vcl.Controls,
  Vcl.Forms, Vcl.StdCtrls, Vcl.ExtCtrls,
  // sgc
  sgcUICore_Theme, sgcUICore_Theme_VCL, sgcEditors_Types, sgcEditors_VCL_Value,
  sgcEditors_VCL_ToggleSwitch, sgcNavigation_Tabs, sgcNavigation_Tabs_VCL,
  sgcNavigation_Dialog, sgcNavigation_Dialog_VCL, sgcToolbar_Model,
  sgcToolbar_VCL, sgcTrader_Decimal, sgcTrader_Types, sgcTrader_Broker,
  sgcTrader_Hub, sgcTrader_UI_Panel, sgcTrader_UI_Notify,
  sgcTrader_UI_OrderEntry_Logic, sgcTrader_UI_Main_Logic;

const
  { the side colours in one place (a colour blind preset can swap them) }
  CS_OE_BUY_COLOR = TColor($004AA316);
  CS_OE_SELL_COLOR = TColor($002626DC);
  CS_OE_BUY_IDLE = TColor($002D5314);
  CS_OE_SELL_IDLE = TColor($001D1D7F);
  CS_OE_OK_COLOR = TColor($005EC522);
  CS_OE_ERROR_COLOR = TColor($006060F0);

type
  TsgcTraderOrderEntryPanel = class(TsgcTraderPanel)
  private
    FBrokerKey: string;
    FSymbol: string;
    FLinkVersion: Int64;
    FOwnSymbol: Boolean;
    FActiveVersion: Int64;
    FHasInstrument: Boolean;
    FInstrument: TsgcTraderInstrument;
    FCaps: TsgcTraderBrokerCapabilities;
    FLastLookup: Int64;
    FBookHandle: Integer;
    FBookVersion: Int64;
    FStatusVersion: Int64;
    FAccountVersion: Int64;
    FHasStatus: Boolean;
    FStatus: TsgcTraderHubStatus;
    FBalances: TArray<TsgcTraderBalance>;
    FBestBid: TsgcTraderDecimal;
    FBestAsk: TsgcTraderDecimal;
    FSide: TsgcTraderSide;
    FOrderType: TsgcTraderOrderType;
    FTimeInForce: TsgcTraderTimeInForce;
    FAppliedLeverage: Integer;
    FMarginMode: TsgcTraderMarginMode;
    FFollow: TsgcTraderOrderEntryFollow;
    FBids: TArray<TsgcTraderBookLevel>;
    FAsks: TArray<TsgcTraderBookLevel>;
    FUpdating: Boolean;
    FEnterSubmits: Boolean;
    FBlockReason: string;
    FMessageUntil: Int64;
    { the block reason shown as the message by a refused send, '' when the
      message has another cause }
    FMessageBlock: string;
    FNow: Int64;
    FMono: string;
    FMutedLabels: TArray<TLabel>;
    FPlaceholder: TLabel;
    FContent: TPanel;
    FHeader: TLabel;
    FSideTabs: TsgcVCLNavigationTabs;
    FTypeBar: TsgcVCLToolbar;
    FTypeItems: array [TsgcTraderOrderType] of TsgcToolbarItem;
    FPerpRow: TPanel;
    FLeverage: TsgcVCLSpinEdit;
    FLeverageBar: TsgcVCLToolbar;
    FMarginItems: array [TsgcTraderMarginMode] of TsgcToolbarItem;
    FPriceRow: TPanel;
    FPrice: TsgcVCLSpinEdit;
    FFollowBox: TPanel;
    FFollowItems: array [tofBid .. tofAsk] of TLabel;
    FFillRow: TPanel;
    FFill: TLabel;
    FStopRow: TPanel;
    FStop: TsgcVCLSpinEdit;
    FQtyRow: TPanel;
    FQty: TsgcVCLSpinEdit;
    FInQuote: TsgcVCLToggleSwitch;
    FPresetBar: TsgcVCLToolbar;
    FTifBar: TsgcVCLToolbar;
    FTifItems: array [ttfGTC .. ttfFOK] of TsgcToolbarItem;
    FOptRow: TPanel;
    FPostOnly: TsgcVCLToggleSwitch;
    FReduceOnly: TsgcVCLToggleSwitch;
    FPreview: TPanel;
    FPreviewCaptions: TArray<TLabel>;
    FPreviewValues: TArray<TLabel>;
    FPreviewReason: TLabel;
    FTextColor: TColor;
    FMutedColor: TColor;
    FButtons: TPanel;
    FBuy: TPanel;
    FSell: TPanel;
    FMessage: TLabel;
    procedure CMChildKey(var Message: TCMChildKey); message CM_CHILDKEY;
    function DoNewRow(const aCaption: string): TPanel;
    function DoNewSpin(aParent: TWinControl; const aName: string)
      : TsgcVCLSpinEdit;
    function DoNewToggle(aParent: TWinControl; const aCaption: string)
      : TsgcVCLToggleSwitch;
    function DoNewBar(aParent: TWinControl): TsgcVCLToolbar;
    function DoAddItem(aBar: TsgcVCLToolbar; aKind: TsgcToolbarItemKind;
      const aCaption: string; aGroup, aTag: Integer): TsgcToolbarItem;
    function DoNewSideButton(aSide: TsgcTraderSide): TPanel;
    procedure DoBuild;
    procedure DoResolveSymbol;
    procedure DoBind(const aBrokerKey, aSymbol: string);
    procedure DoInstrumentReady;
    procedure DoSetupPriceSpin(aSpin: TsgcVCLSpinEdit);
    procedure DoSetupQtySpin;
    procedure DoStack(const aRows: array of TControl);
    procedure DoLayout;
    procedure DoSyncItems;
    procedure DoSetSide(aSide: TsgcTraderSide);
    procedure DoSetType(aType: TsgcTraderOrderType);
    procedure DoPrefillPrice(aForce: Boolean);
    procedure DoSetFollow(aFollow: TsgcTraderOrderEntryFollow);
    procedure DoEnsurePreviewRows(aCount: Integer);
    procedure DoSetSpin(aSpin: TsgcVCLSpinEdit;
      const aValue: TsgcTraderDecimal);
    function DoSpinValue(aSpin: TsgcVCLSpinEdit): TsgcTraderDecimal;
    function DoLimitPrice: TsgcTraderDecimal;
    function DoStopPrice: TsgcTraderDecimal;
    function DoFillPrice: TsgcTraderDecimal;
    function DoReferencePrice: TsgcTraderDecimal;
    function DoBaseQty: TsgcTraderDecimal;
    function DoBaseQtyAt(const aPrice: TsgcTraderDecimal): TsgcTraderDecimal;
    function DoAvailableAsset: string;
    function DoAvailable: TsgcTraderDecimal;
    function DoPostOnly: Boolean;
    function DoOrderKinds: TsgcTraderOrderKinds;
    procedure DoSyncOptions;
    function DoReduceOnly: Boolean;
    procedure DoReadPositions(const aPositions: TArray<TsgcTraderPosition>);
    procedure DoUpdatePreview;
    procedure DoUpdateButtons;
    procedure DoShowMessage(const aText: string; aError: Boolean);
    function DoConfirm(const aTitle, aText: string): Boolean;
    function DoRefusalText(const aResult: TsgcTraderHubResult): string;
    function DoSend(aSide: TsgcTraderSide; aOrderType: TsgcTraderOrderType;
      aPostOnly: Boolean; const aPrice, aLimitPrice, aStopPrice,
      aQty: TsgcTraderDecimal): string;
    procedure OnSideTabChange(Sender: TObject);
    procedure OnTypeClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnTifClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnFollowClick(Sender: TObject);
    procedure OnPresetClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnLeverageClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnPriceChange(Sender: TObject);
    procedure OnInputChange(Sender: TObject);
    procedure OnQuoteChange(Sender: TObject);
    procedure OnSideClick(Sender: TObject);
    procedure OnButtonsResize(Sender: TObject);
  protected
    procedure DoReleaseMarketData; override;
    procedure DoAcquireMarketData; override;
  public
    function IsLatencySensitive: Boolean; override;
    constructor Create(aOwner: TComponent); override;
    destructor Destroy; override;
    procedure FrameTick(aNowMs: Int64); override;
    procedure ApplyTheme(aTheme: TsgcUITheme); override;
    { the symbol of the panel while it follows no link colour }
    procedure SetSymbol(const aBrokerKey, aSymbol: string);
    { a price picked on the order book: the limit price of the ticket, the
      side unchanged, a market order turned into a limit }
    procedure PickPrice(const aPrice: TsgcTraderDecimal);
    { an order asked on the chart: the side, the type (limit or stop market)
      and the price (snapped; the limit or the stop price), the size kept;
      the price stops following the book and the side button takes the
      focus. False before the instrument or for a type it does not list }
    function PrefillOrder(aSide: TsgcTraderSide;
      aOrderType: TsgcTraderOrderType; const aPrice: TsgcTraderDecimal)
      : Boolean;
    { sends the ticket for aSide (the button of the other side only selects
      it) }
    procedure Submit(aSide: TsgcTraderSide);
    { True when an order can be sent: the instrument and the broker status
      are known, trading is allowed and not locked }
    function CanTrade: Boolean;
    { Buy at ask / Sell at bid: a limit order at the best ask (buy) or bid
      (sell) with the size and options of the ticket, post only off, through
      the send path of Submit; the reason when no order was sent, empty when
      it was accepted or the user said no to the confirmation }
    function SendAtBest(aSide: TsgcTraderSide): string;
    { Flatten position: the whole position of the symbol closed with a
      reduce only market order (Hub.ClosePosition, its risk checks and
      confirmation); the reason when nothing was sent, as SendAtBest }
    function FlattenPosition: string;
    { Enter submits the selected side; off by default }
    property EnterSubmits: Boolean read FEnterSubmits write FEnterSubmits;
    property BrokerKey: string read FBrokerKey;
    property Symbol: string read FSymbol;
  end;

implementation

{$R *.dfm}

const
  CS_OE_REFUSAL: array [TsgcTraderHubRefusal] of string = ('Refused',
    'Unknown broker', 'Not live', 'Trading locked', 'Unknown symbol',
    'Unknown order', 'No position', 'Not supported', 'Invalid', 'Risk',
    'Needs confirmation');
  CS_OE_ROW_HEIGHT = 30;
  CS_OE_LEVERAGE_SET = -1;
  CS_OE_FOLLOW_WIDTH = 30;
  CS_OE_FOLLOW_CAPTION: array [tofBid .. tofAsk] of string = ('Bid',
    'Mid', 'Ask');
  CS_OE_FOLLOW_HINT: array [tofBid .. tofAsk] of string =
    ('Follow the best bid', 'Follow the mid price', 'Follow the best ask');

constructor TsgcTraderOrderEntryPanel.Create(aOwner: TComponent);
begin
  inherited Create(aOwner);
  FActiveVersion := -1;
  Title := 'Order entry';
  FTimeInForce := ttfGTC;
  FOrderType := totLimit;
  FMarginMode := tmmIsolated;
  if Screen.Fonts.IndexOf('Cascadia Mono') >= 0 then
    FMono := 'Cascadia Mono'
  else
    FMono := 'Consolas';
  FPlaceholder := DoNewPlaceholder(Self, 'Order entry: waiting for the broker');
  DoBuild;
end;

destructor TsgcTraderOrderEntryPanel.Destroy;
begin
  if (Hub <> nil) and (FBookHandle > 0) then
    Hub.Unsubscribe(FBookHandle);
  FBookHandle := 0;
  inherited;
end;

procedure TsgcTraderOrderEntryPanel.CMChildKey(var Message: TCMChildKey);
begin
  if FEnterSubmits and (Message.CharCode = VK_RETURN) and FHasInstrument then
  begin
    Submit(FSide);
    Message.Result := 1;
  end
  else
    inherited;
end;

function TsgcTraderOrderEntryPanel.DoNewRow(const aCaption: string): TPanel;
var
  oLabel: TLabel;
begin
  Result := TPanel.Create(Self);
  Result.Parent := FContent;
  Result.BevelOuter := bvNone;
  Result.ParentBackground := False;
  Result.ParentColor := True;
  Result.Height := CS_OE_ROW_HEIGHT;
  Result.Align := alTop;
  Result.AlignWithMargins := True;
  Result.Margins.SetBounds(6, 2, 6, 2);
  if aCaption <> '' then
  begin
    oLabel := TLabel.Create(Self);
    oLabel.Parent := Result;
    oLabel.Align := alLeft;
    oLabel.AutoSize := False;
    oLabel.Width := 64;
    oLabel.Layout := tlCenter;
    oLabel.Transparent := True;
    oLabel.Caption := aCaption;
    FMutedLabels := FMutedLabels + [oLabel];
  end;
end;

function TsgcTraderOrderEntryPanel.DoNewSpin(aParent: TWinControl;
  const aName: string): TsgcVCLSpinEdit;
begin
  Result := TsgcVCLSpinEdit.Create(Self);
  Result.Name := aName;
  Result.Parent := aParent;
  Result.Align := alClient;
  Result.ValueType := esvFloat;
  // '.' whatever the Windows locale, a typed ',' still reads as a decimal
  Result.FormatSettings := TsgcTraderOrderEntryLogic.EditorFormatSettings;
  Result.MinValue := 0;
  Result.MaxValue := 1E12;
  Result.Decimals := 2;
  Result.Increment := 1;
  Result.Value := 0;
end;

function TsgcTraderOrderEntryPanel.DoNewToggle(aParent: TWinControl;
  const aCaption: string): TsgcVCLToggleSwitch;
begin
  Result := TsgcVCLToggleSwitch.Create(Self);
  Result.Parent := aParent;
  Result.Align := alLeft;
  Result.Width := 118;
  Result.Caption := aCaption;
  Result.OnChange := OnInputChange;
end;

function TsgcTraderOrderEntryPanel.DoNewBar(aParent: TWinControl)
  : TsgcVCLToolbar;
begin
  Result := TsgcVCLToolbar.Create(Self);
  Result.Parent := aParent;
  Result.Align := alClient;
  Result.ShowCaptions := True;
  Result.ShowHint := True;
end;

function TsgcTraderOrderEntryPanel.DoAddItem(aBar: TsgcVCLToolbar;
  aKind: TsgcToolbarItemKind; const aCaption: string; aGroup, aTag: Integer)
  : TsgcToolbarItem;
begin
  Result := aBar.Items.Add;
  Result.Kind := aKind;
  Result.Caption := aCaption;
  Result.GroupIndex := aGroup;
  Result.Tag := aTag;
end;

function TsgcTraderOrderEntryPanel.DoNewSideButton
  (aSide: TsgcTraderSide): TPanel;
begin
  Result := TPanel.Create(Self);
  Result.Name := 'oe' + CS_OE_SIDE_CAPTION[aSide];
  Result.Parent := FButtons;
  Result.BevelOuter := bvNone;
  Result.ParentBackground := False;
  Result.Font.Color := clWhite;
  Result.Font.Size := 11;
  Result.Font.Style := [fsBold];
  Result.Cursor := crHandPoint;
  Result.ShowHint := True;
  Result.ParentShowHint := False;
  Result.Tag := Ord(aSide);
  Result.Caption := CS_OE_SIDE_CAPTION[aSide];
  Result.OnClick := OnSideClick;
  if aSide = tsBuy then
    Result.Align := alLeft
  else
    Result.Align := alClient;
  Result.AlignWithMargins := True;
  Result.Margins.SetBounds(3, 3, 3, 3);
end;

procedure TsgcTraderOrderEntryPanel.DoBuild;
var
  vType: TsgcTraderOrderType;
  vTif: TsgcTraderTimeInForce;
  vMode: TsgcTraderMarginMode;
  vFollow: TsgcTraderOrderEntryFollow;
  i: Integer;
  oSide: TsgcNavigationTab;
  oFollow: TLabel;
begin
  FContent := TPanel.Create(Self);
  FContent.Parent := Self;
  FContent.BevelOuter := bvNone;
  FContent.ParentBackground := False;
  FContent.ParentColor := True;
  FContent.Align := alClient;
  FContent.Visible := False;
  // the bottom: the side buttons above the inline message
  FButtons := TPanel.Create(Self);
  FButtons.Parent := FContent;
  FButtons.BevelOuter := bvNone;
  FButtons.ParentBackground := False;
  FButtons.ParentColor := True;
  FButtons.Height := 46;
  FButtons.Align := alBottom;
  FButtons.OnResize := OnButtonsResize;
  FBuy := DoNewSideButton(tsBuy);
  FSell := DoNewSideButton(tsSell);
  // on the panel, not the content: a refusal before the instrument is
  // loaded must show too
  FMessage := TLabel.Create(Self);
  FMessage.Name := 'oeMessage';
  FMessage.Parent := Self;
  FMessage.AutoSize := False;
  FMessage.WordWrap := True;
  FMessage.Transparent := True;
  FMessage.Height := 34;
  FMessage.Align := alBottom;
  FMessage.AlignWithMargins := True;
  FMessage.Margins.SetBounds(6, 0, 6, 2);
  FMessage.Caption := '';
  FMessage.Top := 10000;
  // the rows, top to bottom (DoLayout keeps the order)
  FHeader := TLabel.Create(Self);
  FHeader.Parent := FContent;
  FHeader.Align := alTop;
  FHeader.AutoSize := False;
  FHeader.Height := 22;
  FHeader.Layout := tlCenter;
  FHeader.Transparent := True;
  FHeader.Font.Style := [fsBold];
  FHeader.AlignWithMargins := True;
  FHeader.Margins.SetBounds(6, 4, 6, 0);
  FSideTabs := TsgcVCLNavigationTabs.Create(Self);
  FSideTabs.Parent := FContent;
  FSideTabs.Align := alTop;
  FSideTabs.Height := 32;
  FSideTabs.ShowNewButton := False;
  FSideTabs.ShowListButton := False;
  FSideTabs.TabSizing := tsFit;
  for i := Ord(Low(TsgcTraderSide)) to Ord(High(TsgcTraderSide)) do
  begin
    oSide := FSideTabs.Tabs.AddTab(CS_OE_SIDE_CAPTION[TsgcTraderSide(i)]);
    oSide.Closable := False;
  end;
  FSideTabs.ActiveIndex := 0;
  FSideTabs.OnTabChange := OnSideTabChange;
  FTypeBar := DoNewBar(DoNewRow(''));
  FTypeBar.Parent.Height := 32;
  FTypeBar.OnItemClick := OnTypeClick;
  for vType := Low(TsgcTraderOrderType) to High(TsgcTraderOrderType) do
    FTypeItems[vType] := DoAddItem(FTypeBar, tikToggle,
      CS_OE_TYPE_CAPTION[vType], 1, Ord(vType));
  // perpetuals: leverage (applied on Set, after a confirmation), margin mode
  FPerpRow := DoNewRow('Leverage');
  FLeverage := DoNewSpin(FPerpRow, 'oeLeverage');
  FLeverage.Align := alLeft;
  FLeverage.Width := 84;
  FLeverage.ValueType := esvInteger;
  FLeverage.MinValue := 1;
  FLeverage.MaxValue := CS_OE_MAX_LEVERAGE;
  FLeverage.Value := CS_OE_DEFAULT_LEVERAGE;
  FLeverage.Units := 'x';
  FLeverage.OnChange := OnInputChange;
  FLeverageBar := DoNewBar(FPerpRow);
  FLeverageBar.OnItemClick := OnLeverageClick;
  DoAddItem(FLeverageBar, tikButton, 'Set', 0, CS_OE_LEVERAGE_SET).Hint :=
    'Apply the leverage to the symbol';
  for vMode := Low(TsgcTraderMarginMode) to High(TsgcTraderMarginMode) do
    FMarginItems[vMode] := DoAddItem(FLeverageBar, tikToggle,
      IfThen(vMode = tmmCross, 'Cross', 'Isolated'), 3, Ord(vMode));
  FPriceRow := DoNewRow('Price');
  // the quick fill: the price follows the clicked side until the user edits
  // it
  FFollowBox := TPanel.Create(Self);
  FFollowBox.Parent := FPriceRow;
  FFollowBox.BevelOuter := bvNone;
  FFollowBox.ParentBackground := False;
  FFollowBox.ParentColor := True;
  FFollowBox.ShowCaption := False;
  FFollowBox.Align := alRight;
  FFollowBox.Width := 3 * CS_OE_FOLLOW_WIDTH + 4;
  for vFollow := Low(FFollowItems) to High(FFollowItems) do
  begin
    oFollow := TLabel.Create(Self);
    oFollow.Name := 'oeFollow' + CS_OE_FOLLOW_CAPTION[vFollow];
    oFollow.Parent := FFollowBox;
    oFollow.AutoSize := False;
    oFollow.SetBounds(4 + (Ord(vFollow) - Ord(tofBid)) * CS_OE_FOLLOW_WIDTH, 0,
      CS_OE_FOLLOW_WIDTH, CS_OE_ROW_HEIGHT);
    oFollow.Alignment := taCenter;
    oFollow.Layout := tlCenter;
    oFollow.Transparent := True;
    oFollow.Cursor := crHandPoint;
    oFollow.Caption := CS_OE_FOLLOW_CAPTION[vFollow];
    oFollow.Hint := CS_OE_FOLLOW_HINT[vFollow];
    oFollow.ShowHint := True;
    oFollow.Tag := Ord(vFollow);
    oFollow.OnClick := OnFollowClick;
    FFollowItems[vFollow] := oFollow;
  end;
  FPrice := DoNewSpin(FPriceRow, 'oePrice');
  FPrice.OnChange := OnPriceChange;
  // a market order: the estimated fill instead of a price
  FFillRow := DoNewRow('Est. fill');
  FFill := TLabel.Create(Self);
  FFill.Name := 'oeFill';
  FFill.Parent := FFillRow;
  FFill.Align := alClient;
  FFill.AutoSize := False;
  FFill.Alignment := taRightJustify;
  FFill.Layout := tlCenter;
  FFill.Transparent := True;
  FFill.Font.Name := FMono;
  FFill.Caption := '';
  FStopRow := DoNewRow('Stop');
  FStop := DoNewSpin(FStopRow, 'oeStop');
  FStop.OnChange := OnInputChange;
  FQtyRow := DoNewRow('Amount');
  FInQuote := TsgcVCLToggleSwitch.Create(Self);
  FInQuote.Parent := FQtyRow;
  FInQuote.Align := alRight;
  FInQuote.Width := 86;
  FInQuote.Caption := 'Quote';
  FInQuote.Hint := 'Enter the amount in the quote asset';
  FInQuote.ShowHint := True;
  FInQuote.OnChange := OnQuoteChange;
  FQty := DoNewSpin(FQtyRow, 'oeQty');
  FQty.OnChange := OnInputChange;
  FPresetBar := DoNewBar(DoNewRow(''));
  FPresetBar.OnItemClick := OnPresetClick;
  for i := Low(CS_OE_PRESETS) to High(CS_OE_PRESETS) do
    DoAddItem(FPresetBar, tikButton, IntToStr(CS_OE_PRESETS[i]) + '%', 0,
      CS_OE_PRESETS[i]).Hint := 'Percent of the available balance';
  FTifBar := DoNewBar(DoNewRow('Time'));
  FTifBar.OnItemClick := OnTifClick;
  for vTif := Low(FTifItems) to High(FTifItems) do
    FTifItems[vTif] := DoAddItem(FTifBar, tikToggle, CS_OE_TIF_CAPTION[vTif], 2,
      Ord(vTif));
  FOptRow := DoNewRow('');
  FPostOnly := DoNewToggle(FOptRow, 'Post only');
  FReduceOnly := DoNewToggle(FOptRow, 'Reduce only');
  FReduceOnly.Left := 200;
  // the preview: caption / value rows, values right aligned (DoEnsurePreview
  // Rows), the reason of an invalid ticket under them
  FPreview := TPanel.Create(Self);
  FPreview.Name := 'oePreview';
  FPreview.Parent := FContent;
  FPreview.Align := alTop;
  FPreview.BevelOuter := bvNone;
  FPreview.ParentBackground := False;
  FPreview.ParentColor := True;
  FPreview.ShowCaption := False;
  FPreview.AlignWithMargins := True;
  FPreview.Margins.SetBounds(8, 2, 8, 2);
  FPreviewReason := TLabel.Create(Self);
  FPreviewReason.Parent := FPreview;
  FPreviewReason.AutoSize := False;
  FPreviewReason.WordWrap := True;
  FPreviewReason.Transparent := True;
  FPreviewReason.Font.Color := CS_OE_ERROR_COLOR;
  FPreviewReason.Visible := False;
  FPreviewReason.Anchors := [akLeft, akTop, akRight];
  FTextColor := clWhite;
  FMutedColor := clGray;
  DoSyncItems;
  DoLayout;
  DoUpdateButtons;
end;

procedure TsgcTraderOrderEntryPanel.OnButtonsResize(Sender: TObject);
begin
  FBuy.Width := Max(40, FButtons.ClientWidth div 2 - 6);
end;

procedure TsgcTraderOrderEntryPanel.SetSymbol(const aBrokerKey,
  aSymbol: string);
begin
  if aSymbol <> '' then
    FOwnSymbol := True;
  if (Hub <> nil) and ((aBrokerKey <> FBrokerKey) or (aSymbol <> FSymbol)) then
    DoBind(aBrokerKey, aSymbol);
end;

procedure TsgcTraderOrderEntryPanel.PickPrice(const aPrice: TsgcTraderDecimal);
var
  vType: TsgcTraderOrderType;
begin
  if not FHasInstrument or (aPrice.Sign <= 0) then
    Exit;
  // the picked price stays: the editor stops following the bid, mid or ask
  FFollow := tofNone;
  vType := TsgcTraderOrderEntryLogic.PickedOrderType(FOrderType);
  if vType <> FOrderType then
    DoSetType(vType);
  DoSetSpin(FPrice, TsgcTraderOrderEntryLogic.SnapPrice(FInstrument, aPrice));
  DoSyncItems;
  DoUpdatePreview;
end;

function TsgcTraderOrderEntryPanel.PrefillOrder(aSide: TsgcTraderSide;
  aOrderType: TsgcTraderOrderType; const aPrice: TsgcTraderDecimal): Boolean;
var
  vPrefill: TsgcTraderOrderEntryPrefill;
  oButton: TPanel;
begin
  Result := False;
  if not FHasInstrument then
    Exit;
  vPrefill := TsgcTraderOrderEntryLogic.Prefill(FInstrument, aSide,
    aOrderType, aPrice);
  if not vPrefill.Valid then
    Exit;
  if vPrefill.Side <> FSide then
    DoSetSide(vPrefill.Side);
  if vPrefill.OrderType <> FOrderType then
    DoSetType(vPrefill.OrderType);
  // the chart price stays: the editor stops following the bid, mid or ask
  FFollow := vPrefill.Follow;
  if TsgcTraderOrderEntryLogic.HasLimitPrice(FOrderType) then
    DoSetSpin(FPrice, vPrefill.LimitPrice);
  if TsgcTraderOrderEntryLogic.HasStopPrice(FOrderType) then
    DoSetSpin(FStop, vPrefill.StopPrice);
  DoSyncItems;
  DoUpdateButtons;
  DoUpdatePreview;
  // the button of the side sends it
  if FSide = tsBuy then
    oButton := FBuy
  else
    oButton := FSell;
  if oButton.CanFocus then
    oButton.SetFocus;
  Result := True;
end;

procedure TsgcTraderOrderEntryPanel.DoResolveSymbol;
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
  // no symbol from the link or the user: the active broker and its default
  // symbol, again when the active broker changes
  if not FOwnSymbol and (Hub.ActiveBrokerVersion <> FActiveVersion) and
    sgcTraderPanelDefaultSource(Hub, vKey, vSymbol) then
    FActiveVersion := Hub.ActiveBrokerVersion;
  if (vKey <> '') and ((vKey <> FBrokerKey) or (vSymbol <> FSymbol)) then
    DoBind(vKey, vSymbol);
end;

procedure TsgcTraderOrderEntryPanel.DoBind(const aBrokerKey, aSymbol: string);
begin
  if FBookHandle > 0 then
    Hub.Unsubscribe(FBookHandle);
  FBookHandle := 0;
  FBookVersion := 0;
  FStatusVersion := 0;
  FAccountVersion := 0;
  FHasStatus := False;
  FHasInstrument := False;
  FBrokerKey := aBrokerKey;
  FSymbol := aSymbol;
  FLastLookup := 0;
  FBestBid := TsgcTraderDecimal.Zero;
  FBestAsk := TsgcTraderDecimal.Zero;
  FBalances := nil;
  FFollow := TsgcTraderOrderEntryLogic.SideFollow(FSide);
  FBids := nil;
  FAsks := nil;
  FAppliedLeverage := 0;
  FContent.Visible := False;
  FPlaceholder.Caption := 'No data: ' + aSymbol;
  FPlaceholder.Visible := True;
  if (aBrokerKey <> '') and (aSymbol <> '') then
    FBookHandle := Hub.Subscribe(aBrokerKey, aSymbol, stBook);
end;

procedure TsgcTraderOrderEntryPanel.DoSetupPriceSpin(aSpin: TsgcVCLSpinEdit);
begin
  aSpin.Decimals := TsgcTraderOrderEntryLogic.StepDecimals
    (FInstrument.PriceTick);
  if FInstrument.PriceTick.Sign > 0 then
    aSpin.Increment := FInstrument.PriceTick.ToDouble
  else
    aSpin.Increment := 1;
  aSpin.Units := FInstrument.Symbol.Quote;
end;

procedure TsgcTraderOrderEntryPanel.DoSetupQtySpin;
begin
  if FInQuote.Checked then
  begin
    FQty.Decimals := 2;
    FQty.Increment := 1;
    FQty.Units := FInstrument.Symbol.Quote;
  end
  else
  begin
    FQty.Decimals := TsgcTraderOrderEntryLogic.StepDecimals
      (FInstrument.LotStep);
    if FInstrument.LotStep.Sign > 0 then
      FQty.Increment := FInstrument.LotStep.ToDouble
    else
      FQty.Increment := 1;
    FQty.Units := FInstrument.Symbol.Base;
  end;
end;

procedure TsgcTraderOrderEntryPanel.DoInstrumentReady;
var
  vTypes: TsgcTraderOrderEntryTypes;
  vType: TsgcTraderOrderType;
  vMax: Integer;
begin
  FHasInstrument := True;
  FCaps := Hub.Capabilities(FBrokerKey);
  // the order kinds of the instrument; when it reports none, the paper
  // engine runs every order type, the venue adapters market and limit only.
  // A selection the new symbol does not support falls back to limit
  vTypes := TsgcTraderOrderEntryLogic.SupportedTypes(FInstrument.OrderKinds,
    FBrokerKey.StartsWith(CS_SGCTRADER_HUB_PAPER + ':'));
  for vType := Low(TsgcTraderOrderType) to High(TsgcTraderOrderType) do
    FTypeItems[vType].Visible := vType in vTypes;
  FOrderType := TsgcTraderOrderEntryLogic.FallbackType(vTypes, FOrderType);
  FUpdating := True;
  try
    DoSetupPriceSpin(FPrice);
    DoSetupPriceSpin(FStop);
    DoSetupQtySpin;
    FPrice.Value := 0;
    FStop.Value := 0;
    FQty.Value := 0;
    if FInstrument.MaxLeverage > 1 then
      vMax := FInstrument.MaxLeverage
    else
      vMax := CS_OE_MAX_LEVERAGE;
    FLeverage.MaxValue := vMax;
    FLeverage.Value := Min(CS_OE_DEFAULT_LEVERAGE, vMax);
  finally
    FUpdating := False;
  end;
  FHeader.Caption := FSymbol + '   ' + IfThen(FInstrument.Kind = tmkLinearPerp,
    'perpetual', 'spot') + '   ' + FBrokerKey;
  FPlaceholder.Visible := False;
  FContent.Visible := True;
  DoSyncItems;
  DoLayout;
  DoPrefillPrice(True);
  DoUpdateButtons;
  DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.DoStack(const aRows: array of TControl);
var
  i, vTop: Integer;
begin
  vTop := 0;
  for i := Low(aRows) to High(aRows) do
    if aRows[i].Visible then
    begin
      aRows[i].Top := vTop;
      Inc(vTop, aRows[i].Height + 8);
    end;
end;

procedure TsgcTraderOrderEntryPanel.DoLayout;
var
  vPerp: Boolean;
begin
  vPerp := FHasInstrument and (FInstrument.Kind = tmkLinearPerp);
  FContent.DisableAlign;
  try
    FPerpRow.Visible := vPerp;
    FMarginItems[tmmCross].Visible := bcMarginMode in FCaps;
    FMarginItems[tmmIsolated].Visible := bcMarginMode in FCaps;
    FPriceRow.Visible := TsgcTraderOrderEntryLogic.HasLimitPrice(FOrderType);
    FFillRow.Visible := FOrderType = totMarket;
    FStopRow.Visible := TsgcTraderOrderEntryLogic.HasStopPrice(FOrderType);
    FTifBar.Parent.Visible := TsgcTraderOrderEntryLogic.HasLimitPrice
      (FOrderType);
    DoSyncOptions;
    FPostOnly.Visible := (FOrderType = totLimit) and
      TsgcTraderOrderEntryLogic.PostOnlyAllowed(DoOrderKinds);
    FReduceOnly.Visible := vPerp;
    FOptRow.Visible := FPostOnly.Visible or FReduceOnly.Visible;
    DoStack([FHeader, FSideTabs, FTypeBar.Parent, FPerpRow, FStopRow, FPriceRow,
      FFillRow, FQtyRow, FPresetBar.Parent, FTifBar.Parent, FOptRow, FPreview]);
  finally
    FContent.EnableAlign;
  end;
end;

function TsgcTraderOrderEntryPanel.DoOrderKinds: TsgcTraderOrderKinds;
begin
  if FHasInstrument then
    Result := FInstrument.OrderKinds
  else
    Result := [];
end;

procedure TsgcTraderOrderEntryPanel.DoSyncOptions;
var
  vTif: TsgcTraderTimeInForce;
  vKinds: TsgcTraderOrderKinds;
begin
  // the time in force options and post only of the instrument: hidden when
  // it does not list their order kind; an unsupported choice goes back to
  // GTC, an unsupported post only is cleared
  vKinds := DoOrderKinds;
  for vTif := Low(FTifItems) to High(FTifItems) do
    FTifItems[vTif].Visible := TsgcTraderOrderEntryLogic.TifAllowed(vKinds,
      FOrderType, vTif);
  if not TsgcTraderOrderEntryLogic.TifAllowed(vKinds, FOrderType, FTimeInForce)
  then
  begin
    FTimeInForce := ttfGTC;
    DoSyncItems;
  end;
  if FPostOnly.Checked and not TsgcTraderOrderEntryLogic.PostOnlyAllowed(vKinds)
  then
    FPostOnly.Checked := False;
end;

procedure TsgcTraderOrderEntryPanel.DoSyncItems;
var
  vType: TsgcTraderOrderType;
  vTif: TsgcTraderTimeInForce;
  vMode: TsgcTraderMarginMode;
  vFollow: TsgcTraderOrderEntryFollow;
begin
  for vType := Low(TsgcTraderOrderType) to High(TsgcTraderOrderType) do
    FTypeItems[vType].Down := vType = FOrderType;
  for vTif := Low(FTifItems) to High(FTifItems) do
    FTifItems[vTif].Down := vTif = FTimeInForce;
  for vMode := Low(TsgcTraderMarginMode) to High(TsgcTraderMarginMode) do
    FMarginItems[vMode].Down := vMode = FMarginMode;
  for vFollow := Low(FFollowItems) to High(FFollowItems) do
    if vFollow = FFollow then
    begin
      FFollowItems[vFollow].Font.Style := [fsBold, fsUnderline];
      FFollowItems[vFollow].Font.Color := FTextColor;
    end
    else
    begin
      FFollowItems[vFollow].Font.Style := [];
      FFollowItems[vFollow].Font.Color := FMutedColor;
    end;
end;

procedure TsgcTraderOrderEntryPanel.DoSetSide(aSide: TsgcTraderSide);
begin
  FSide := aSide;
  if FSideTabs.ActiveIndex <> Ord(aSide) then
  begin
    FUpdating := True;
    try
      FSideTabs.ActiveIndex := Ord(aSide);
    finally
      FUpdating := False;
    end;
  end;
  FFollow := TsgcTraderOrderEntryLogic.SideFollow(aSide);
  DoSyncItems;
  DoPrefillPrice(True);
  DoUpdateButtons;
  DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.DoSetType(aType: TsgcTraderOrderType);
begin
  FOrderType := aType;
  DoSyncItems;
  DoLayout;
  DoPrefillPrice(False);
  DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.DoPrefillPrice(aForce: Boolean);
var
  vPrice: TsgcTraderDecimal;
begin
  if not FHasInstrument then
    Exit;
  // the limit price follows the bid, mid or ask until the user types or
  // steps it; never while the user is in the editor
  if (FFollow <> tofNone) and not FPrice.Focused then
  begin
    vPrice := TsgcTraderOrderEntryLogic.FollowPrice(FInstrument, FFollow,
      FBestBid, FBestAsk);
    if (vPrice.Sign > 0) and (aForce or (vPrice <> DoSpinValue(FPrice))) then
      DoSetSpin(FPrice, vPrice);
  end;
  // the stop starts at the side price (a buy at the bid, a sell at the ask)
  vPrice := TsgcTraderOrderEntryLogic.FollowPrice(FInstrument,
    TsgcTraderOrderEntryLogic.SideFollow(FSide), FBestBid, FBestAsk);
  if (vPrice.Sign > 0) and (aForce or (FStop.Value <= 0)) then
    DoSetSpin(FStop, vPrice);
end;

procedure TsgcTraderOrderEntryPanel.DoSetFollow
  (aFollow: TsgcTraderOrderEntryFollow);
begin
  FFollow := aFollow;
  DoSyncItems;
  DoPrefillPrice(True);
  DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.DoEnsurePreviewRows(aCount: Integer);
var
  oRow: TPanel;
  oCaption, oValue: TLabel;
begin
  while Length(FPreviewCaptions) < aCount do
  begin
    oRow := TPanel.Create(Self);
    oRow.Parent := FPreview;
    oRow.BevelOuter := bvNone;
    oRow.ParentBackground := False;
    oRow.ParentColor := True;
    oRow.ShowCaption := False;
    oRow.Height := 18;
    oRow.Top := 1000 + Length(FPreviewCaptions) * 20;
    oRow.Align := alTop;
    oCaption := TLabel.Create(Self);
    oCaption.Parent := oRow;
    oCaption.Align := alLeft;
    oCaption.Layout := tlCenter;
    oCaption.Transparent := True;
    oCaption.Font.Color := FMutedColor;
    oValue := TLabel.Create(Self);
    oValue.Parent := oRow;
    oValue.Align := alClient;
    oValue.AutoSize := False;
    oValue.Alignment := taRightJustify;
    oValue.Layout := tlCenter;
    oValue.Transparent := True;
    oValue.Font.Name := FMono;
    oValue.Font.Color := FTextColor;
    FPreviewCaptions := FPreviewCaptions + [oCaption];
    FPreviewValues := FPreviewValues + [oValue];
  end;
end;

function TsgcTraderOrderEntryPanel.DoFillPrice: TsgcTraderDecimal;
var
  vBest, vQty: TsgcTraderDecimal;
begin
  // a market order: the average fill of the quantity walking the book
  if FSide = tsBuy then
    vBest := FBestAsk
  else
    vBest := FBestBid;
  vQty := DoSpinValue(FQty);
  if FInQuote.Checked then
    vQty := TsgcTraderOrderEntryLogic.QtyFromQuote(FInstrument, vQty, vBest)
  else
    vQty := TsgcTraderOrderEntryLogic.SnapQty(FInstrument, vQty);
  if FSide = tsBuy then
    Result := TsgcTraderOrderEntryLogic.EstimateFill(FInstrument, FAsks, vQty)
  else
    Result := TsgcTraderOrderEntryLogic.EstimateFill(FInstrument, FBids, vQty);
  if Result.Sign <= 0 then
    Result := vBest;
end;

procedure TsgcTraderOrderEntryPanel.DoSetSpin(aSpin: TsgcVCLSpinEdit;
  const aValue: TsgcTraderDecimal);
begin
  FUpdating := True;
  try
    aSpin.Value := aValue.ToDouble;
  finally
    FUpdating := False;
  end;
end;

function TsgcTraderOrderEntryPanel.DoSpinValue(aSpin: TsgcVCLSpinEdit)
  : TsgcTraderDecimal;
begin
  // the editor holds a Double: back to an exact decimal at its precision
  Result := TsgcTraderOrderEntryLogic.EditorValue(aSpin.Value, aSpin.Decimals);
end;

function TsgcTraderOrderEntryPanel.DoLimitPrice: TsgcTraderDecimal;
begin
  Result := TsgcTraderOrderEntryLogic.SnapPrice(FInstrument,
    DoSpinValue(FPrice));
end;

function TsgcTraderOrderEntryPanel.DoStopPrice: TsgcTraderDecimal;
begin
  Result := TsgcTraderOrderEntryLogic.SnapPrice(FInstrument,
    DoSpinValue(FStop));
end;

function TsgcTraderOrderEntryPanel.DoReferencePrice: TsgcTraderDecimal;
begin
  if TsgcTraderOrderEntryLogic.HasLimitPrice(FOrderType) then
    Result := DoLimitPrice
  else if TsgcTraderOrderEntryLogic.HasStopPrice(FOrderType) then
    Result := DoStopPrice
  else
    Result := DoFillPrice;
end;

function TsgcTraderOrderEntryPanel.DoBaseQty: TsgcTraderDecimal;
var
  vValue: TsgcTraderDecimal;
begin
  vValue := DoSpinValue(FQty);
  if FInQuote.Checked then
    Result := TsgcTraderOrderEntryLogic.QtyFromQuote(FInstrument, vValue,
      DoReferencePrice)
  else
    Result := TsgcTraderOrderEntryLogic.SnapQty(FInstrument, vValue);
end;

function TsgcTraderOrderEntryPanel.DoBaseQtyAt(const aPrice: TsgcTraderDecimal)
  : TsgcTraderDecimal;
var
  vValue: TsgcTraderDecimal;
begin
  // DoBaseQty at a given price: a size in the quote currency turns into
  // base units at aPrice
  vValue := DoSpinValue(FQty);
  if FInQuote.Checked then
    Result := TsgcTraderOrderEntryLogic.QtyFromQuote(FInstrument,
      vValue, aPrice)
  else
    Result := TsgcTraderOrderEntryLogic.SnapQty(FInstrument, vValue);
end;

function TsgcTraderOrderEntryPanel.DoAvailableAsset: string;
begin
  if FInstrument.Kind = tmkLinearPerp then
    Result := IfThen(FInstrument.Symbol.Settle <> '', FInstrument.Symbol.Settle,
      FInstrument.Symbol.Quote)
  else if FSide = tsBuy then
    Result := FInstrument.Symbol.Quote
  else
    Result := FInstrument.Symbol.Base;
end;

function TsgcTraderOrderEntryPanel.DoAvailable: TsgcTraderDecimal;
begin
  Result := sgcTraderOrderEntryAvailable(FBalances, DoAvailableAsset,
    FInstrument.Kind = tmkLinearPerp);
end;

function TsgcTraderOrderEntryPanel.DoPostOnly: Boolean;
begin
  Result := (FOrderType = totLimit) and FPostOnly.Checked;
end;

function TsgcTraderOrderEntryPanel.DoReduceOnly: Boolean;
begin
  Result := (FInstrument.Kind = tmkLinearPerp) and FReduceOnly.Checked;
end;

procedure TsgcTraderOrderEntryPanel.DoReadPositions(const aPositions
  : TArray<TsgcTraderPosition>);
var
  i: Integer;
begin
  if FAppliedLeverage > 0 then
    Exit;
  for i := 0 to High(aPositions) do
    if (aPositions[i].Symbol = FSymbol) and (aPositions[i].Leverage > 0) then
    begin
      FAppliedLeverage := aPositions[i].Leverage;
      FUpdating := True;
      try
        FLeverage.Value := FAppliedLeverage;
      finally
        FUpdating := False;
      end;
      Break;
    end;
end;

procedure TsgcTraderOrderEntryPanel.DoUpdatePreview;
var
  vPreview: TsgcTraderOrderEntryPreview;
  vPrice, vQty: TsgcTraderDecimal;
  vRows: TsgcTraderOrderEntryRows;
  vReason: Boolean;
  i: Integer;
begin
  if not FHasInstrument then
    Exit;
  vPrice := DoReferencePrice;
  vQty := DoBaseQty;
  vPreview := TsgcTraderOrderEntryLogic.Preview(FInstrument, FSide, FOrderType,
    DoPostOnly, vPrice, vQty, Round(FLeverage.Value), CS_OE_MMR);
  if FFillRow.Visible then
  begin
    if vPrice.Sign > 0 then
      FFill.Caption := '~ ' + TsgcTraderOrderEntryLogic.FormatValue(vPrice,
        FInstrument.PriceTick) + ' ' + FInstrument.Symbol.Quote
    else
      FFill.Caption := 'No book yet';
  end;
  vRows := TsgcTraderOrderEntryLogic.PreviewRows(FInstrument, vPreview,
    DoAvailable, DoAvailableAsset, vQty, FInQuote.Checked);
  DoEnsurePreviewRows(Length(vRows));
  FPreview.DisableAlign;
  try
    for i := 0 to High(FPreviewCaptions) do
    begin
      FPreviewCaptions[i].Parent.Visible := i <= High(vRows);
      if i <= High(vRows) then
      begin
        FPreviewCaptions[i].Caption := vRows[i].Caption;
        FPreviewValues[i].Caption := vRows[i].Value;
      end;
    end;
    vReason := not vPreview.Valid and (vPrice.Sign > 0) and (vQty.Sign > 0);
    FPreviewReason.Caption := IfThen(vReason, vPreview.Reason, '');
    FPreviewReason.Visible := vReason;
    FPreviewReason.SetBounds(0, Length(vRows) * 18 + 2,
      FPreview.ClientWidth, 30);
    FPreview.Height := Length(vRows) * 18 + IfThen(vReason, 34, 2);
  finally
    FPreview.EnableAlign;
  end;
end;

procedure TsgcTraderOrderEntryPanel.DoUpdateButtons;
var
  vEnabled: Boolean;
  vBase: string;
begin
  if not FHasInstrument then
    FBlockReason := 'Waiting for the instrument'
  else if not FHasStatus then
    FBlockReason := 'Waiting for the broker'
  else if FStatus.TradingLocked then
    FBlockReason := 'Trading locked: run Unlock trading in the command palette'
  else if not FStatus.TradingAllowed then
    FBlockReason := IfThen(FStatus.BlockReason <> '', FStatus.BlockReason,
      'The broker is not live')
  else
    FBlockReason := '';
  vEnabled := FBlockReason = '';
  // a refusal shown for a block (trading locked, broker not live) goes when
  // that block does; other messages keep their timeout
  if (FMessageBlock <> '') and (FMessageBlock <> FBlockReason) then
  begin
    FMessageBlock := '';
    FMessageUntil := 0;
    FMessage.Caption := '';
  end;
  vBase := '';
  if FHasInstrument then
    vBase := ' ' + FInstrument.Symbol.Base;
  FBuy.Caption := CS_OE_SIDE_CAPTION[tsBuy] + vBase;
  FSell.Caption := CS_OE_SIDE_CAPTION[tsSell] + vBase;
  FBuy.Enabled := vEnabled;
  FSell.Enabled := vEnabled;
  FBuy.Hint := FBlockReason;
  FSell.Hint := FBlockReason;
  if vEnabled and (FSide = tsBuy) then
    FBuy.Color := CS_OE_BUY_COLOR
  else
    FBuy.Color := CS_OE_BUY_IDLE;
  if vEnabled and (FSide = tsSell) then
    FSell.Color := CS_OE_SELL_COLOR
  else
    FSell.Color := CS_OE_SELL_IDLE;
end;

procedure TsgcTraderOrderEntryPanel.DoShowMessage(const aText: string;
  aError: Boolean);
begin
  FMessage.Caption := aText;
  FMessageBlock := '';
  if aError then
  begin
    FMessage.Font.Color := CS_OE_ERROR_COLOR;
    FMessageUntil := FNow + 15000;
  end
  else
  begin
    FMessage.Font.Color := CS_OE_OK_COLOR;
    FMessageUntil := FNow + 8000;
  end;
end;

function TsgcTraderOrderEntryPanel.DoConfirm(const aTitle,
  aText: string): Boolean;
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
    oDialog.CancelButton := dcbNo;
    Result := oDialog.Execute;
  finally
    oDialog.Free;
  end;
end;

function TsgcTraderOrderEntryPanel.DoRefusalText(const aResult
  : TsgcTraderHubResult): string;
begin
  Result := CS_OE_REFUSAL[aResult.Refusal];
  if aResult.Reason <> '' then
    Result := Result + ': ' + aResult.Reason;
end;

procedure TsgcTraderOrderEntryPanel.Submit(aSide: TsgcTraderSide);
begin
  if Hub = nil then
  begin
    DoShowMessage('Not connected to the hub', True);
    Exit;
  end;
  if not FHasInstrument then
  begin
    DoShowMessage('Instrument not loaded yet', True);
    Exit;
  end;
  if aSide <> FSide then
  begin
    DoSetSide(aSide);
    Exit;
  end;
  DoSend(FSide, FOrderType, DoPostOnly, DoReferencePrice, DoLimitPrice,
    DoStopPrice, DoBaseQty);
end;

function TsgcTraderOrderEntryPanel.DoSend(aSide: TsgcTraderSide;
  aOrderType: TsgcTraderOrderType; aPostOnly: Boolean;
  const aPrice, aLimitPrice, aStopPrice, aQty: TsgcTraderDecimal): string;
var
  vOrder: TsgcTraderOrder;
  vResult: TsgcTraderHubResult;
  vPreview: TsgcTraderOrderEntryPreview;
  vSummary: string;
  vDeclined: Boolean;
begin
  // the one send path of the ticket, Buy at ask and Sell at bid: the block
  // reason, the preview checks, then the hub with its risk confirmation
  Result := '';
  if FBlockReason <> '' then
  begin
    Result := FBlockReason;
    DoShowMessage(Result, True);
    FMessageBlock := Result;
    Exit;
  end;
  vPreview := TsgcTraderOrderEntryLogic.Preview(FInstrument, aSide, aOrderType,
    aPostOnly, aPrice, aQty, Round(FLeverage.Value), CS_OE_MMR);
  if not vPreview.Valid then
  begin
    Result := vPreview.Reason;
    DoShowMessage(Result, True);
    Exit;
  end;
  vOrder := TsgcTraderOrderEntryLogic.BuildOrder(FSymbol, aSide, aOrderType,
    FTimeInForce, aPostOnly, DoReduceOnly, aLimitPrice, aStopPrice, aQty);
  vSummary := TsgcTraderOrderEntryLogic.Summary(vOrder, FInstrument);
  vResult := sgcTraderSendConfirmed(
    function(aConfirmed: Boolean): TsgcTraderHubResult
    begin
      Result := Hub.PlaceOrder(FBrokerKey, vOrder, aConfirmed);
    end, function(aReason: string): Boolean
    begin
      Result := DoConfirm('Confirm the order', aReason + sLineBreak + sLineBreak
        + vSummary);
    end, vDeclined);
  if vDeclined then
  begin
    DoShowMessage('Not sent: ' + vSummary, True);
    Exit;
  end;
  if vResult.Accepted then
  begin
    DoShowMessage('Sent: ' + vSummary, False);
    // the hub only notifies fills, rejections and risk blocks: the toast of
    // an accepted order comes from here
    sgcTraderNotify(tnkSuccess, 'Order placed', vSummary);
  end
  else
  begin
    Result := DoRefusalText(vResult);
    DoShowMessage(Result, True);
  end;
end;

function TsgcTraderOrderEntryPanel.CanTrade: Boolean;
begin
  Result := (Hub <> nil) and FHasInstrument and FHasStatus and
    FStatus.TradingAllowed and not FStatus.TradingLocked;
end;

function TsgcTraderOrderEntryPanel.SendAtBest(aSide: TsgcTraderSide): string;
var
  vPrice, vQty: TsgcTraderDecimal;
begin
  if Hub = nil then
    Result := 'Not connected to the hub'
  else if not FHasInstrument then
    Result := 'Instrument not loaded yet'
  else
  begin
    // a limit at the touch: post only off, the TIF, size and reduce only of
    // the ticket
    vPrice := TsgcTraderOrderEntryLogic.AtBestPrice(aSide, FBestBid, FBestAsk);
    vQty := DoBaseQtyAt(vPrice);
    Result := TsgcTraderOrderEntryLogic.AtBestRefusal(aSide, vPrice, vQty);
    if Result = '' then
      Exit(DoSend(aSide, totLimit, False, vPrice, vPrice,
        TsgcTraderDecimal.Zero, vQty));
  end;
  DoShowMessage(Result, True);
end;

function TsgcTraderOrderEntryPanel.FlattenPosition: string;
var
  vResult: TsgcTraderHubResult;
  vSymbol: string;
  vDeclined: Boolean;
begin
  if Hub = nil then
    Result := 'Not connected to the hub'
  else if not FHasInstrument then
    Result := 'Instrument not loaded yet'
  else if FBlockReason <> '' then
    Result := FBlockReason
  else
    Result := TsgcTraderOrderEntryLogic.FlattenRefusal(FInstrument);
  if Result = '' then
  begin
    // the Close of the positions tab: a reduce only market order for the
    // whole position, risk checks and confirmation in the hub
    vSymbol := FSymbol;
    vResult := sgcTraderSendConfirmed(
      function(aConfirmed: Boolean): TsgcTraderHubResult
      begin
        Result := Hub.ClosePosition(FBrokerKey, vSymbol, aConfirmed);
      end, function(aReason: string): Boolean
      begin
        Result := DoConfirm('Close the ' + vSymbol + ' position?',
          aReason + sLineBreak + sLineBreak +
          'A reduce only market order closes the whole position.');
      end, vDeclined);
    if vDeclined then
      Exit;
    if vResult.Accepted then
    begin
      DoShowMessage('Sent: close the ' + vSymbol + ' position', False);
      sgcTraderNotify(tnkSuccess, 'Flatten position',
        'A reduce only market order closes the ' + vSymbol + ' position');
      Exit;
    end;
    Result := DoRefusalText(vResult);
  end;
  DoShowMessage(Result, True);
  if Result = FBlockReason then
    FMessageBlock := Result;
end;

procedure TsgcTraderOrderEntryPanel.OnSideTabChange(Sender: TObject);
begin
  if not FUpdating and (FSideTabs.ActiveIndex >= 0) then
    DoSetSide(TsgcTraderSide(FSideTabs.ActiveIndex));
end;

procedure TsgcTraderOrderEntryPanel.OnTypeClick(Sender: TObject;
  aItem: TsgcToolbarItem);
begin
  DoSetType(TsgcTraderOrderType(aItem.Tag));
end;

procedure TsgcTraderOrderEntryPanel.OnTifClick(Sender: TObject;
  aItem: TsgcToolbarItem);
begin
  FTimeInForce := TsgcTraderTimeInForce(aItem.Tag);
  DoSyncItems;
end;

procedure TsgcTraderOrderEntryPanel.OnFollowClick(Sender: TObject);
begin
  DoSetFollow(TsgcTraderOrderEntryFollow(TComponent(Sender).Tag));
end;

procedure TsgcTraderOrderEntryPanel.OnPresetClick(Sender: TObject;
  aItem: TsgcToolbarItem);
var
  vPrice, vQty, vQuote: TsgcTraderDecimal;
begin
  if not FHasInstrument then
    Exit;
  vPrice := DoReferencePrice;
  if vPrice.Sign <= 0 then
  begin
    DoShowMessage('No price yet', True);
    Exit;
  end;
  vQty := TsgcTraderOrderEntryLogic.PresetQty(FInstrument, FSide, aItem.Tag,
    DoAvailable, vPrice, Round(FLeverage.Value));
  if vQty.Sign <= 0 then
  begin
    DoShowMessage('No ' + DoAvailableAsset + ' available', True);
    Exit;
  end;
  if FInQuote.Checked and TsgcTraderOrderEntryLogic.TryNotional(vPrice, vQty,
    vQuote) then
    DoSetSpin(FQty, vQuote.RoundToStep(TsgcTraderDecimal.Create(1, 2),
      trmFloor))
  else
    DoSetSpin(FQty, vQty);
  DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.OnLeverageClick(Sender: TObject;
  aItem: TsgcToolbarItem);
var
  vLeverage: Integer;
  vMode: TsgcTraderMarginMode;
  vResult: TsgcTraderHubResult;
begin
  if not FHasInstrument then
    Exit;
  if aItem.Tag = CS_OE_LEVERAGE_SET then
  begin
    vLeverage := Round(FLeverage.Value);
    if not DoConfirm('Change the leverage',
      Format('Set the leverage of %s to %dx?', [FSymbol, vLeverage])) then
      Exit;
    vResult := Hub.SetLeverage(FBrokerKey, FSymbol, vLeverage);
    if vResult.Accepted then
    begin
      FAppliedLeverage := vLeverage;
      DoShowMessage(Format('Leverage %dx set', [vLeverage]), False);
    end
    else
      DoShowMessage(DoRefusalText(vResult), True);
  end
  else
  begin
    vMode := TsgcTraderMarginMode(aItem.Tag);
    if (vMode <> FMarginMode) and DoConfirm('Change the margin mode',
      Format('Use %s margin for %s?', [LowerCase(aItem.Caption), FSymbol])) then
    begin
      vResult := Hub.SetMarginMode(FBrokerKey, FSymbol, vMode);
      if vResult.Accepted then
      begin
        FMarginMode := vMode;
        DoShowMessage(aItem.Caption + ' margin set', False);
      end
      else
        DoShowMessage(DoRefusalText(vResult), True);
    end;
    DoSyncItems;
  end;
end;

procedure TsgcTraderOrderEntryPanel.OnPriceChange(Sender: TObject);
begin
  if FUpdating then
    Exit;
  // typed or stepped by the user: the price stays where it is
  FFollow := tofNone;
  DoSyncItems;
  DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.OnInputChange(Sender: TObject);
begin
  if not FUpdating then
    DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.OnQuoteChange(Sender: TObject);
var
  vRaw, vPrice, vValue: TsgcTraderDecimal;
begin
  if FUpdating or not FHasInstrument then
    Exit;
  vRaw := DoSpinValue(FQty);
  vPrice := DoReferencePrice;
  if FInQuote.Checked then
  begin
    // base to quote
    if not TsgcTraderOrderEntryLogic.TryNotional(vPrice,
      TsgcTraderOrderEntryLogic.SnapQty(FInstrument, vRaw), vValue) then
      vValue := TsgcTraderDecimal.Zero;
    vValue := vValue.RoundToStep(TsgcTraderDecimal.Create(1, 2), trmFloor);
  end
  else
    vValue := TsgcTraderOrderEntryLogic.QtyFromQuote(FInstrument, vRaw, vPrice);
  FUpdating := True;
  try
    DoSetupQtySpin;
  finally
    FUpdating := False;
  end;
  DoSetSpin(FQty, vValue);
  DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.OnSideClick(Sender: TObject);
begin
  Submit(TsgcTraderSide(TComponent(Sender).Tag));
end;

function TsgcTraderOrderEntryPanel.IsLatencySensitive: Boolean;
begin
  Result := True;
end;

procedure TsgcTraderOrderEntryPanel.DoReleaseMarketData;
begin
  // off screen: the book subscription and the prices taken from it go; the
  // target and what the user typed stay
  if FBookHandle > 0 then
    Hub.Unsubscribe(FBookHandle);
  FBookHandle := 0;
  FBookVersion := 0;
  FBids := nil;
  FAsks := nil;
  FBestBid := TsgcTraderDecimal.Zero;
  FBestAsk := TsgcTraderDecimal.Zero;
end;

procedure TsgcTraderOrderEntryPanel.DoAcquireMarketData;
begin
  // on screen again: subscribe at once, the next book read brings the prices
  if (FBookHandle = 0) and (FBrokerKey <> '') and (FSymbol <> '') then
    FBookHandle := Hub.Subscribe(FBrokerKey, FSymbol, stBook);
end;

procedure TsgcTraderOrderEntryPanel.FrameTick(aNowMs: Int64);
var
  vStatus: TsgcTraderHubStatus;
  vAccount: TsgcTraderHubAccount;
  vBook: TsgcTraderHubBook;
  vChanged: Boolean;
begin
  FNow := aNowMs;
  if Hub = nil then
    Exit;
  DoResolveSymbol;
  if (FMessageUntil > 0) and (aNowMs > FMessageUntil) then
  begin
    FMessageUntil := 0;
    FMessageBlock := '';
    FMessage.Caption := '';
  end;
  if FBrokerKey = '' then
    Exit;
  if Hub.TryReadStatus(FBrokerKey, FStatusVersion, vStatus) then
  begin
    FStatus := vStatus;
    FHasStatus := True;
    DoUpdateButtons;
  end;
  if not FHasInstrument then
  begin
    if aNowMs - FLastLookup >= 500 then
    begin
      FLastLookup := aNowMs;
      if Hub.TryGetInstrument(FBrokerKey, FSymbol, FInstrument) then
        DoInstrumentReady;
    end;
    if not FHasInstrument then
      Exit;
  end;
  vChanged := False;
  if Hub.TryReadAccount(FBrokerKey, FAccountVersion, vAccount) then
  begin
    FBalances := vAccount.Balances;
    DoReadPositions(vAccount.Positions);
    vChanged := True;
  end;
  if (FBookHandle > 0) and Hub.TryReadBook(FBookHandle, FBookVersion, vBook) and
    vBook.Valid then
  begin
    // the snapshot arrays are kept as they are (no copy): the estimated fill
    // of a market order walks them
    FBids := vBook.Bids;
    FAsks := vBook.Asks;
    if Length(vBook.Bids) > 0 then
      FBestBid := TsgcTraderDecimal.FromTicks(vBook.Bids[0].PriceTicks,
        FInstrument.PriceTick);
    if Length(vBook.Asks) > 0 then
      FBestAsk := TsgcTraderDecimal.FromTicks(vBook.Asks[0].PriceTicks,
        FInstrument.PriceTick);
    DoPrefillPrice(False);
    // a followed limit price and a market order move with the book
    if (FFollow <> tofNone) or not TsgcTraderOrderEntryLogic.HasLimitPrice
      (FOrderType) then
      vChanged := True;
  end;
  if vChanged then
    DoUpdatePreview;
end;

procedure TsgcTraderOrderEntryPanel.ApplyTheme(aTheme: TsgcUITheme);
var
  vDef: TsgcUIThemeDef;
  i: Integer;
begin
  inherited ApplyTheme(aTheme);
  vDef := sgcUIThemeDef(aTheme);
  FSideTabs.Theme := aTheme;
  FTypeBar.Theme := aTheme;
  FLeverageBar.Theme := aTheme;
  FPresetBar.Theme := aTheme;
  FTifBar.Theme := aTheme;
  FLeverage.Theme := aTheme;
  FPrice.Theme := aTheme;
  FStop.Theme := aTheme;
  FQty.Theme := aTheme;
  FInQuote.Theme := aTheme;
  FPostOnly.Theme := aTheme;
  FReduceOnly.Theme := aTheme;
  FTextColor := sgcUIColorToVCL(vDef.Text);
  FMutedColor := sgcUIColorToVCL(vDef.TextMuted);
  FHeader.Font.Color := FTextColor;
  FFill.Font.Color := FTextColor;
  for i := 0 to High(FPreviewCaptions) do
  begin
    FPreviewCaptions[i].Font.Color := FMutedColor;
    FPreviewValues[i].Font.Color := FTextColor;
  end;
  for i := 0 to High(FMutedLabels) do
    FMutedLabels[i].Font.Color := FMutedColor;
  DoSyncItems;
  DoUpdateButtons;
end;

end.
