{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UITest;

{$I sgcVer.inc}
// UI automation of the main flows (Phase 7.3). The unit is compiled into the
// app ONLY when SGC_TRADER_UITEST is defined (build\run_uitest.ps1), so the
// release build never contains it.
// The driver runs on the UI thread from a timer state machine. Every step
// performs a user action through the message or event handler that the user
// action triggers (keys to the main form and to the palette edit, toolbar
// item clicks, button and label clicks, grid cell clicks, menu item clicks),
// then waits on a data condition with a deadline (never a plain Sleep) and
// asserts. A failed flow saves a screenshot of the main window.
// SGC_TRADER_UITEST_OUT names the folder of uitest_flows.txt and of the
// screenshots; the driver does nothing when it is not set. The confirm
// dialogs are answered through GsgcTaskDialogShowHook.

interface

implementation

uses
  Winapi.Windows, Winapi.Messages, System.SysUtils, System.Classes,
  System.TypInfo, System.Rtti, System.Math, System.StrUtils, System.UITypes,
  System.Generics.Collections, Vcl.Forms, Vcl.Graphics, Vcl.Controls,
  Vcl.ExtCtrls, Vcl.StdCtrls, Vcl.Menus, Vcl.Imaging.pngimage,
  // sgc
  sgcNavigation_Dialog, sgcNavigation_Dock, sgcNavigation_Dock_VCL,
  sgcNavigation_Palette, sgcNavigation_Palette_VCL,
  sgcToolbar_Model, sgcToolbar_VCL, sgcGrid_Columns, sgcGrid_VCL,
  sgcEditors_VCL, sgcEditors_VCL_Lookup, sgcTrader_Types, sgcTrader_Credentials,
  sgcTrader_Hub, sgcTrader_UI_Panel, sgcTrader_UI_Chart,
  sgcTrader_UI_Chart_Orders, sgcTrader_UI_Chart_Indicators,
  sgcTrader_UI_OrderBook, sgcTrader_UI_Trades, sgcTrader_UI_Watchlist,
  sgcTrader_UI_OrderEntry, sgcTrader_UI_Account, sgcTrader_UI_Commands,
  sgcTrader_UI_Settings;

const
  CS_UITEST_TICK = 200;
  CS_UITEST_TOTAL_MS = 540000;
  CS_UITEST_FLOWS: array [1 .. 13] of string = ('Start', 'Palette', 'Chart',
    'Order', 'ChartRequest', 'Workspace', 'Settings', 'Lock', 'Exit', 'Hide',
    'ChartToolbar', 'Brokers', 'TradingCommands');
  // flow 12: a broker id that is not in sgcTraderHubBrokerIds, as an older
  // or hand-edited settings file can hold
  CS_UITEST_OLD_BROKER = 'oldbroker';
  // flow 10: CS_TRADER_PANEL_RELEASE_MS of sgcTrader_UI_Panel (declared in
  // its implementation section)
  CS_UITEST_RELEASE_MS = 5000;

type
  TsgcTraderUITestChart = class(TsgcTraderChartPanel);
  TsgcTraderUITestControl = class(TControl);
  TsgcTraderUITestGrid = class(TsgcVCLGrid);
  TsgcTraderUITestPanel = class(TsgcTraderPanel);

  TsgcTraderUITest = class
  private
    FTimer: TTimer;
    FDir: string;
    FLines: TStringList;
    FStarted: UInt64;
    FFlow: Integer;
    FStep: Integer;
    FDeadline: UInt64;
    FMark: UInt64;
    FData: string;
    FChart: TsgcTraderChartPanel;
    FBook: TsgcTraderOrderBookPanel;
    FTrades: TsgcTraderTradesPanel;
    FWatch: TsgcTraderWatchlistPanel;
    FEntry: TsgcTraderOrderEntryPanel;
    FAccount: TsgcTraderAccountPanel;
    FFirstLast: Double;
    FValue: Double;
    FCount: Integer;
    FCount2: Integer;
    FText: string;
    FCid: string;
    FHidden: TArray<TsgcDockPanel>;
    FHideText: string;
    procedure OnTimer(Sender: TObject);
    procedure DoStep;
    procedure DoSave;
    procedure DoNext(aTimeoutMs: Integer);
    function DoWait(aCond: Boolean; const aWhat: string): Boolean;
    procedure DoResult(const aState, aText: string);
    procedure DoPass(const aText: string);
    procedure DoFail(const aText: string);
    procedure DoCleanup;
    procedure DoFindPanels;
    function DoMissingData: string;
    function DoOrderCount: Integer;
    function DoOrderLines: Integer;
    function DoNewOrderId: string;
    function DoAccountGrid(const aKey: string; out aRow: Integer): TsgcVCLGrid;
    function DoAccountRow(const aKey: string): Integer;
    function DoSetLimitPrice(aFactor: Double): Boolean;
    procedure DoClickBuy;
    procedure DoOpenSettings;
    procedure DoFlow1;
    procedure DoFlow2;
    procedure DoFlow3;
    procedure DoFlow4;
    procedure DoFlow5;
    procedure DoFlow6;
    procedure DoFlow7;
    procedure DoFlow8;
    procedure DoFlow9;
    procedure DoFlow10;
    procedure DoFlow11;
    procedure DoFlow12;
    procedure DoFlow13;
    procedure DoShowHidden;
  public
    constructor Create;
    destructor Destroy; override;
  end;

var
  GTest: TsgcTraderUITest;
  GAnswer: TModalResult = mrYes;
  GHookCount: Integer;

procedure DoAutoAnswer(aController: TsgcTaskDialogController);
begin
  Inc(GHookCount);
  aController.ClickButton(GAnswer);
end;

{ helpers: read the state through RTTI, act through the user paths }

function DoNum(aValue: Double): string;
begin
  Result := FloatToStr(aValue, TFormatSettings.Invariant);
end;

function DoField(aObj: TObject; const aName: string): TValue;
var
  vCtx: TRttiContext;
  vField: TRttiField;
begin
  vField := vCtx.GetType(aObj.ClassType).GetField(aName);
  if vField = nil then
    raise Exception.Create('no field ' + aObj.ClassName + '.' + aName);
  Result := vField.GetValue(aObj);
end;

function DoProp(aObj: TObject; const aName: string): TValue;
var
  vCtx: TRttiContext;
  vProp: TRttiProperty;
begin
  vProp := vCtx.GetType(aObj.ClassType).GetProperty(aName);
  if vProp = nil then
    raise Exception.Create('no property ' + aObj.ClassName + '.' + aName);
  Result := vProp.GetValue(aObj);
end;

procedure DoSetProp(aObj: TObject; const aName: string; const aValue: TValue);
var
  vCtx: TRttiContext;
  vProp: TRttiProperty;
begin
  vProp := vCtx.GetType(aObj.ClassType).GetProperty(aName);
  if vProp = nil then
    raise Exception.Create('no property ' + aObj.ClassName + '.' + aName);
  vProp.SetValue(aObj, aValue);
end;

function DoBool(aObj: TObject; const aName: string): Boolean;
begin
  Result := (aObj <> nil) and DoField(aObj, aName).AsBoolean;
end;

function DoFloat(aObj: TObject; const aName: string): Double;
begin
  Result := 0;
  if aObj <> nil then
    Result := DoField(aObj, aName).AsExtended;
end;

function DoOrd(aObj: TObject; const aName: string): Integer;
begin
  Result := DoField(aObj, aName).AsOrdinal;
end;

function DoNumber(const aValue: TValue): Double;
begin
  case aValue.Kind of
    tkInteger, tkInt64:
      Result := aValue.AsInt64;
    tkFloat:
      Result := aValue.AsExtended;
  else
    Result := 0;
  end;
end;

function DoMain: TForm;
begin
  Result := Application.MainForm;
end;

function DoCommands: TsgcTraderCommands;
begin
  Result := DoField(DoMain, 'FCommands').AsObject as TsgcTraderCommands;
end;

function DoPalette: TsgcVCLCommandPalette;
begin
  Result := DoField(DoMain, 'FPalette').AsObject as TsgcVCLCommandPalette;
end;

function DoPaletteOpen: Boolean;
begin
  Result := DoPalette.Visible and (DoPalette.Popup <> nil) and
    DoPalette.Popup.Edit.HandleAllocated;
end;

function DoStatusText: string;
var
  oBar: TObject;
  oPanel: TObject;
  vCtx: TRttiContext;
  vProp: TRttiProperty;
begin
  Result := '?';
  oBar := DoField(DoMain, 'FStatusBar').AsObject;
  oPanel := TsgcVCLStatusBar(oBar).Panels[0];
  vProp := vCtx.GetType(oPanel.ClassType).GetProperty('Text');
  if vProp = nil then
    vProp := vCtx.GetType(oPanel.ClassType).GetProperty('Caption');
  if vProp <> nil then
    Result := vProp.GetValue(oPanel).ToString;
end;

function DoPanelCount: Integer;
begin
  Result := TObjectList<TsgcTraderPanel>(DoField(DoMain, 'FPanels')
    .AsObject).Count;
end;

function DoItemOf(aBar: TsgcVCLToolbar; const aCaption: string): Integer;
var
  i: Integer;
begin
  Result := -1;
  for i := 0 to aBar.Items.Count - 1 do
    if SameText(Trim(TsgcToolbarItem(aBar.Items.Items[i]).Caption), aCaption)
    then
      Exit(i);
end;

function DoCaptions(aBar: TsgcVCLToolbar): string;
var
  i: Integer;
begin
  Result := '';
  for i := 0 to aBar.Items.Count - 1 do
    Result := Result + '"' + TsgcToolbarItem(aBar.Items.Items[i])
      .Caption + '" ';
end;

procedure DoKey(aControl: TWinControl; aKey: Word);
begin
  SendMessage(aControl.Handle, WM_KEYDOWN, aKey, 0);
  SendMessage(aControl.Handle, WM_KEYUP, aKey, 0);
end;

procedure DoType(aControl: TWinControl; const aText: string);
var
  i: Integer;
begin
  for i := 1 to Length(aText) do
    SendMessage(aControl.Handle, WM_CHAR, Ord(aText[i]), 0);
end;

// the KeyPreview handler of the main window, as a key press reaches it
procedure DoFormKey(aKey: Word; aShift: TShiftState);
var
  vKey: Word;
begin
  vKey := aKey;
  if Assigned(DoMain.OnKeyDown) then
    DoMain.OnKeyDown(DoMain, vKey, aShift);
end;

// presses the shortcut of a command; False when it has none
function DoCommandKey(const aId: string): Boolean;
var
  oCommand: TsgcTraderCommand;
  vKey: Word;
  vShift: TShiftState;
begin
  oCommand := DoCommands.Find(aId);
  Result := (oCommand <> nil) and (oCommand.ShortCut <> 0);
  if Result then
  begin
    ShortCutToKey(oCommand.ShortCut, vKey, vShift);
    DoFormKey(vKey, vShift);
  end;
end;

function DoResultIndex(const aText: string): Integer;
var
  i: Integer;
  oModel: TsgcCommandPaletteModel;
begin
  Result := -1;
  oModel := DoPalette.Model;
  for i := 0 to oModel.ResultCount - 1 do
    if SameText(Trim(oModel.Results[i].Caption), aText) then
      Exit(i);
  for i := 0 to oModel.ResultCount - 1 do
    if ContainsText(oModel.Results[i].Caption, aText) and
      not ContainsText(oModel.Results[i].Caption, aText + ':') then
      Exit(i);
end;

function DoResultsText: string;
var
  i: Integer;
begin
  Result := '';
  for i := 0 to Min(DoPalette.Model.ResultCount, 8) - 1 do
    Result := Result + '"' + DoPalette.Model.Results[i].Caption + '" ';
end;

// the arrow keys move the palette selection to aIndex, then Enter
function DoPick(aIndex: Integer): Boolean;
var
  n: Integer;
  oEdit: TWinControl;
begin
  oEdit := DoPalette.Popup.Edit;
  n := 0;
  while (DoPalette.Model.ItemIndex < aIndex) and (n < 200) do
  begin
    DoKey(oEdit, VK_DOWN);
    Inc(n);
  end;
  while (DoPalette.Model.ItemIndex > aIndex) and (n < 400) do
  begin
    DoKey(oEdit, VK_UP);
    Inc(n);
  end;
  Result := DoPalette.Model.ItemIndex = aIndex;
  if Result then
    DoKey(oEdit, VK_RETURN);
end;

function DoBarStep(aChart: TsgcTraderChartPanel): Double;
var
  vCtx: TRttiContext;
  vField: TRttiField;
  vBars, vA, vB: TValue;
  n: Integer;
begin
  Result := 0;
  vBars := DoField(aChart, 'FBars');
  n := vBars.GetArrayLength;
  if n < 3 then
    Exit;
  vA := vBars.GetArrayElement(n - 3);
  vB := vBars.GetArrayElement(n - 2);
  for vField in vCtx.GetType(vA.TypeInfo).GetFields do
    if ContainsText(vField.Name, 'Time') then
      Exit(DoNumber(vField.GetValue(vB.GetReferenceToRawData)) -
        DoNumber(vField.GetValue(vA.GetReferenceToRawData)));
end;

function DoBarCount(aChart: TsgcTraderChartPanel): Integer;
begin
  Result := DoField(aChart, 'FBars').GetArrayLength;
end;

function DoGridRows(aGrid: TObject): Integer;
begin
  Result := -1;
  if aGrid is TsgcVCLGrid then
    Result := TsgcVCLGrid(aGrid).Data.ViewCount;
end;

function DoPriceOf(const aCaption: string): Double;
var
  vText: string;
  p: Integer;
begin
  vText := Copy(aCaption, Pos('@ ', aCaption) + 2, MaxInt);
  p := Pos(' ', vText);
  if p > 0 then
    vText := Copy(vText, 1, p - 1);
  Result := StrToFloatDef(vText, 0, TFormatSettings.Invariant);
end;

function DoSettingsDialog: TForm;
var
  i: Integer;
begin
  Result := nil;
  for i := 0 to Screen.FormCount - 1 do
    if (Screen.Forms[i] is TsgcTraderSettingsDialog) and Screen.Forms[i].Visible
    then
      Exit(Screen.Forms[i]);
end;

// paints aControl into a PNG, with aPopup (a window of its own, nil for
// none) at its place on screen; the image grows to show all of aPopup
procedure DoShotOf(aControl, aPopup: TWinControl; const aFile: string);
var
  oBmp: TBitmap;
  oPng: TPngImage;
  vArea, vRect: TRect;
  vOrigin: TPoint;
begin
  vArea := Rect(0, 0, aControl.ClientWidth, aControl.ClientHeight);
  vRect := Rect(0, 0, 0, 0);
  if aPopup <> nil then
  begin
    GetWindowRect(aPopup.Handle, vRect);
    vOrigin := aControl.ScreenToClient(vRect.TopLeft);
    vRect := Bounds(vOrigin.X, vOrigin.Y, vRect.Width, vRect.Height);
    vArea := TRect.Union(vArea, vRect);
  end;
  oBmp := TBitmap.Create;
  try
    oBmp.PixelFormat := pf24bit;
    oBmp.SetSize(vArea.Width, vArea.Height);
    oBmp.Canvas.Brush.Color := clBtnFace;
    oBmp.Canvas.FillRect(Rect(0, 0, vArea.Width, vArea.Height));
    // the lock keeps VCL from freeing the bitmap DC partway through PaintTo
    oBmp.Canvas.Lock;
    try
      aControl.PaintTo(oBmp.Canvas.Handle, -vArea.Left, -vArea.Top);
      if aPopup <> nil then
        aPopup.PaintTo(oBmp.Canvas.Handle, vRect.Left - vArea.Left,
          vRect.Top - vArea.Top);
    finally
      oBmp.Canvas.Unlock;
    end;
    oPng := TPngImage.Create;
    try
      oPng.Assign(oBmp);
      oPng.SaveToFile(aFile);
    finally
      oPng.Free;
    end;
  finally
    oBmp.Free;
  end;
end;

procedure DoShot(const aFile: string);
var
  oPopup: TWinControl;
begin
  // the open palette is a window of its own, painted at its place on the form
  oPopup := nil;
  if DoPalette.Visible and (DoPalette.Popup <> nil) and
    DoPalette.Popup.HandleAllocated and DoPalette.Popup.Visible then
    oPopup := DoPalette.Popup;
  DoShotOf(DoMain, oPopup, aFile);
end;

// the broker profile dialog, declared in the implementation section of
// sgcTrader_UI_Settings: found by its class name
function DoBrokerDialog: TForm;
var
  i: Integer;
begin
  Result := nil;
  for i := 0 to Screen.FormCount - 1 do
    if (Screen.Forms[i].ClassName = 'TsgcTraderBrokerDialog') and
      Screen.Forms[i].Visible then
      Exit(Screen.Forms[i]);
end;

// the first toolbar under aParent with an item aCaption
function DoFindBar(aParent: TWinControl; const aCaption: string)
  : TsgcVCLToolbar;
var
  i: Integer;
begin
  Result := nil;
  for i := 0 to aParent.ControlCount - 1 do
  begin
    if (aParent.Controls[i] is TsgcVCLToolbar) and
      (DoItemOf(TsgcVCLToolbar(aParent.Controls[i]), aCaption) >= 0) then
      Exit(TsgcVCLToolbar(aParent.Controls[i]));
    if aParent.Controls[i] is TWinControl then
    begin
      Result := DoFindBar(TWinControl(aParent.Controls[i]), aCaption);
      if Result <> nil then
        Exit;
    end;
  end;
end;

function DoFindPanel(aClass: TClass): TsgcTraderPanel;
var
  oList: TObjectList<TsgcTraderPanel>;
  i: Integer;
begin
  Result := nil;
  oList := TObjectList<TsgcTraderPanel>(DoField(DoMain, 'FPanels').AsObject);
  // the first linked panel on screen, else the first of the class
  for i := 0 to oList.Count - 1 do
    if (oList[i].ClassType = aClass) and oList[i].Showing and
      (oList[i].LinkColor <> tlcNone) then
      Exit(oList[i]);
  for i := 0 to oList.Count - 1 do
    if oList[i].ClassType = aClass then
      Exit(oList[i]);
end;

{ TsgcTraderUITest }

constructor TsgcTraderUITest.Create;
begin
  inherited Create;
  FLines := TStringList.Create;
  FDir := GetEnvironmentVariable('SGC_TRADER_UITEST_OUT');
  FFlow := 1;
  FTimer := TTimer.Create(nil);
  FTimer.Interval := CS_UITEST_TICK;
  FTimer.OnTimer := OnTimer;
  FTimer.Enabled := FDir <> '';
end;

destructor TsgcTraderUITest.Destroy;
begin
  GsgcTaskDialogShowHook := nil;
  FTimer.Free;
  FLines.Free;
  inherited;
end;

procedure TsgcTraderUITest.OnTimer(Sender: TObject);
begin
  if (DoMain = nil) or not DoMain.Visible then
    Exit;
  if FStarted = 0 then
  begin
    FStarted := GetTickCount64;
    GsgcTaskDialogShowHook := DoAutoAnswer;
    FLines.Add('uitest start ' + FormatDateTime('yyyy-mm-dd hh:nn:ss', Now) +
      ' ' + {$IFDEF WIN64}'Win64'{$ELSE}'Win32'{$ENDIF});
  end;
  FTimer.Enabled := False;
  try
    try
      if (FFlow <> 9) and (FFlow <= High(CS_UITEST_FLOWS)) and
        (GetTickCount64 - FStarted > CS_UITEST_TOTAL_MS) then
        DoFail('total deadline of the run');
      DoStep;
    except
      on E: Exception do
        DoFail('exception ' + E.ClassName + ': ' + E.Message);
    end;
    DoSave;
  finally
    FTimer.Enabled := FFlow <= High(CS_UITEST_FLOWS);
  end;
end;

procedure TsgcTraderUITest.DoSave;
begin
  // the results file is rewritten often: a failed write (a reader holds
  // the file) is retried by the next save
  try
    FLines.SaveToFile(FDir + '\uitest_flows.txt');
  except
    on EStreamError do;
  end;
end;

procedure TsgcTraderUITest.DoStep;
begin
  case FFlow of
    1:
      DoFlow1;
    2:
      DoFlow2;
    3:
      DoFlow3;
    4:
      DoFlow4;
    5:
      DoFlow5;
    6:
      DoFlow6;
    7:
      DoFlow7;
    8:
      DoFlow8;
    9:
      DoFlow9;
    10:
      DoFlow10;
    11:
      DoFlow11;
    12:
      DoFlow12;
    13:
      DoFlow13;
  end;
end;

procedure TsgcTraderUITest.DoNext(aTimeoutMs: Integer);
begin
  Inc(FStep);
  FDeadline := GetTickCount64 + UInt64(aTimeoutMs);
end;

function TsgcTraderUITest.DoWait(aCond: Boolean; const aWhat: string): Boolean;
begin
  Result := aCond;
  if not Result and (GetTickCount64 > FDeadline) then
    DoFail('timeout waiting for ' + aWhat);
end;

procedure TsgcTraderUITest.DoResult(const aState, aText: string);
begin
  FLines.Add(Format('flow %d %s: %s %s', [FFlow, CS_UITEST_FLOWS[FFlow],
    aState, aText]));
  DoSave;
  // the order: 1, 11 ChartToolbar (the default workspace), 2 to 8, 10 Hide,
  // 12 Brokers, 13 TradingCommands, then 9 Exit, which closes the app (the
  // run script writes the result line of flow 9)
  case FFlow of
    1:
      FFlow := 11;
    11:
      FFlow := 2;
    8:
      FFlow := 10;
    10:
      FFlow := 12;
    13:
      FFlow := 9;
  else
    Inc(FFlow);
  end;
  FStep := 0;
  FDeadline := GetTickCount64 + 30000;
  FData := '';
end;

procedure TsgcTraderUITest.DoPass(const aText: string);
begin
  DoResult('PASS', aText);
end;

procedure TsgcTraderUITest.DoFail(const aText: string);
var
  vFile: string;
begin
  vFile := FDir + '\uitest_fail_flow' + IntToStr(FFlow) + '.png';
  try
    DoShot(vFile);
  except
    on E: Exception do
      vFile := 'none (' + E.Message + ')';
  end;
  try
    DoCleanup;
  except
    on E: Exception do
      FData := FData + ' cleanup: ' + E.Message;
  end;
  DoResult('FAIL', aText + '; ' + FData + ' screenshot=' + vFile);
end;

procedure TsgcTraderUITest.DoCleanup;
var
  oForm: TForm;
  oPicker: TObject;
begin
  GAnswer := mrYes;
  if DoPalette.Visible then
    DoPalette.Close;
  if FChart <> nil then
  begin
    oPicker := DoField(FChart, 'FPicker').AsObject;
    if (oPicker is TForm) and TForm(oPicker).Visible then
      TForm(oPicker).Close;
  end;
  oForm := DoBrokerDialog;
  if oForm <> nil then
    oForm.ModalResult := mrCancel;
  oForm := DoSettingsDialog;
  if oForm <> nil then
    oForm.ModalResult := mrCancel;
  if (FFlow = 8) and (Pos('(Trading locked)', DoStatusText) > 0) then
    DoCommandKey(CS_TRADER_CMD_UNLOCK);
  if FFlow = 10 then
    DoShowHidden;
end;

procedure TsgcTraderUITest.DoFindPanels;
begin
  FChart := TsgcTraderChartPanel(DoFindPanel(TsgcTraderChartPanel));
  FBook := TsgcTraderOrderBookPanel(DoFindPanel(TsgcTraderOrderBookPanel));
  FTrades := TsgcTraderTradesPanel(DoFindPanel(TsgcTraderTradesPanel));
  FWatch := TsgcTraderWatchlistPanel(DoFindPanel(TsgcTraderWatchlistPanel));
  FEntry := TsgcTraderOrderEntryPanel(DoFindPanel(TsgcTraderOrderEntryPanel));
  FAccount := TsgcTraderAccountPanel(DoFindPanel(TsgcTraderAccountPanel));
end;

function TsgcTraderUITest.DoMissingData: string;
var
  vStatus: TsgcTraderHubStatus;
  vVersion: Int64;
  vCtx: TRttiContext;
  vState: string;
begin
  Result := '';
  vStatus := Default (TsgcTraderHubStatus);
  if (FChart = nil) or not DoBool(FChart, 'FHasInstrument') or
    not(DoFloat(FChart, 'FLastPrice') > 0) or (DoBarCount(FChart) < 3) then
    Result := Result + 'chart ';
  if (FBook = nil) or not DoBool(FBook, 'FHasBook') or
    (DoOrd(FBook, 'FBidCount') <= 0) or (DoOrd(FBook, 'FAskCount') <= 0) then
    Result := Result + 'book ';
  if (FTrades = nil) or not DoBool(FTrades, 'FHasInstrument') or
    (DoGridRows(DoField(FTrades, 'FGrid').AsObject) <= 0) then
    Result := Result + 'trades ';
  if (FWatch = nil) or not DoBool(FWatch, 'FLive') or
    (DoProp(DoField(FWatch, 'FRows').AsObject, 'Count').AsInteger <= 0) then
    Result := Result + 'watchlist ';
  if (FEntry = nil) or not DoBool(FEntry, 'FHasInstrument') then
    Result := Result + 'entry ';
  if (FAccount = nil) or not DoBool(FAccount, 'FHasAccount') or
    not DoBool(FAccount, 'FHasStatus') then
    Result := Result + 'account ';
  vState := '?';
  vVersion := 0;
  if (FChart <> nil) and FChart.Hub.TryReadStatus(FChart.BrokerKey, vVersion,
    vStatus) then
    vState := vCtx.GetType(TypeInfo(TsgcTraderHubStatus)).GetField('State')
      .GetValue(@vStatus).ToString;
  if not EndsText('Live', vState) or not vStatus.MarketDataLive then
    Result := Result + 'session(' + vState + ') ';
  FData := 'state=' + vState + ' status="' + DoStatusText + '"';
end;

function TsgcTraderUITest.DoOrderCount: Integer;
begin
  Result := DoField(FChart, 'FOrders').GetArrayLength;
end;

function TsgcTraderUITest.DoOrderLines: Integer;
var
  i: Integer;
begin
  Result := 0;
  for i := 0 to FChart.Chart.Drawings.Count - 1 do
    if sgcTraderChartIsOrderKey(FChart.Chart.Drawings[i].Key) then
      Inc(Result);
end;

// the newest open order of the chart symbol
function TsgcTraderUITest.DoNewOrderId: string;
var
  vOrders: TValue;
  vOrder: TsgcTraderOrder;
  i: Integer;
begin
  Result := '';
  vOrders := DoField(FChart, 'FOrders');
  for i := 0 to vOrders.GetArrayLength - 1 do
  begin
    vOrder := vOrders.GetArrayElement(i).AsType<TsgcTraderOrder>;
    if (vOrder.Side = tsBuy) and
      (Abs(StrToFloatDef(vOrder.Price.ToString, 0, TFormatSettings.Invariant) -
      FValue) < FValue * 0.0001) then
      Result := vOrder.ClientOrderId;
  end;
end;

// the grids of a panel, the nested ones included
procedure DoFindGrids(aParent: TWinControl; aList: TList<TsgcVCLGrid>);
var
  i: Integer;
begin
  for i := 0 to aParent.ControlCount - 1 do
  begin
    if aParent.Controls[i] is TsgcVCLGrid then
      aList.Add(TsgcVCLGrid(aParent.Controls[i]));
    if aParent.Controls[i] is TWinControl then
      DoFindGrids(TWinControl(aParent.Controls[i]), aList);
  end;
end;

function DoActionColumn(aGrid: TsgcVCLGrid): Integer;
var
  i: Integer;
begin
  Result := -1;
  for i := 0 to aGrid.Columns.Count - 1 do
    if aGrid.Columns[i].FieldName = 'action' then
      Exit(i);
end;

// the account grid with an action column (open orders) that lists aKey
function TsgcTraderUITest.DoAccountGrid(const aKey: string; out aRow: Integer)
  : TsgcVCLGrid;
var
  oList: TList<TsgcVCLGrid>;
  oGrid: TsgcVCLGrid;
  r, vStore: Integer;
begin
  Result := nil;
  aRow := -1;
  oList := TList<TsgcVCLGrid>.Create;
  try
    DoFindGrids(FAccount, oList);
    for oGrid in oList do
      if DoActionColumn(oGrid) >= 0 then
        for r := 0 to oGrid.Data.ViewCount - 1 do
        begin
          vStore := oGrid.Data.ViewRow(r);
          if (vStore >= 0) and (oGrid.Data.StoreKeyOf(vStore) = aKey) then
          begin
            aRow := r;
            Exit(oGrid);
          end;
        end;
  finally
    oList.Free;
  end;
end;

function TsgcTraderUITest.DoAccountRow(const aKey: string): Integer;
begin
  DoAccountGrid(aKey, Result);
end;

// a limit price aFactor times the last price of the chart, typed into the
// price box of the order entry; the size makes about 1200 quote
function TsgcTraderUITest.DoSetLimitPrice(aFactor: Double): Boolean;
var
  vLast, vPrice, vQty: Double;
  oPrice: TObject;
begin
  vLast := DoFloat(FChart, 'FLastPrice');
  vPrice := RoundTo(vLast * aFactor, -2);
  vQty := Floor(1200 / vPrice * 10000) / 10000;
  FValue := vPrice;
  oPrice := DoField(FEntry, 'FPrice').AsObject;
  DoSetProp(oPrice, 'Value', TValue.From<Double>(vPrice));
  DoSetProp(DoField(FEntry, 'FQty').AsObject, 'Value',
    TValue.From<Double>(vQty));
  Result := Abs(DoNumber(DoProp(oPrice, 'Value')) - vPrice) < 0.000001;
  FData := FData + ' last=' + DoNum(vLast) + ' price=' + DoNum(vPrice) + ' qty='
    + DoNum(vQty);
end;

procedure TsgcTraderUITest.DoClickBuy;
begin
  // the Buy button: its OnClick submits the side of its Tag
  TsgcTraderUITestControl(DoField(FEntry, 'FBuy').AsObject).Click;
end;

procedure TsgcTraderUITest.DoOpenSettings;
var
  oBar: TsgcVCLToolbar;
  vIndex: Integer;
begin
  oBar := DoField(DoMain, 'FToolbar').AsObject as TsgcVCLToolbar;
  vIndex := (DoField(DoMain, 'FSettingsItem')
    .AsObject as TsgcToolbarItem).Index;
  // the dialog is modal: the click runs outside this timer event so the
  // timer keeps driving the dialog
  TThread.ForceQueue(nil, procedure
    begin
      oBar.ClickItem(vIndex);
    end);
end;

{ 1. start: the default workspace with data in every panel }

procedure TsgcTraderUITest.DoFlow1;
var
  vMissing: string;
begin
  case FStep of
    0:
      DoNext(120000);
    1:
      begin
        DoFindPanels;
        vMissing := DoMissingData;
        if not DoWait(vMissing = '', 'panel data, missing: ' + vMissing) then
          Exit;
        FFirstLast := DoFloat(FChart, 'FLastPrice');
        DoShot(FDir + '\uitest_default_workspace.png');
        DoPass(Format('t=%ds panels=%d chart=%s last=%s bars=%d book=%s ' +
          'bids=%d asks=%d trades=%s rows=%d watchlist rows=%d entry=%s ' +
          'account ok, %s', [Integer((GetTickCount64 - FStarted) div 1000),
          DoPanelCount, FChart.Symbol, DoNum(FFirstLast), DoBarCount(FChart),
          FBook.Symbol, DoOrd(FBook, 'FBidCount'), DoOrd(FBook, 'FAskCount'),
          DoField(FTrades, 'FSymbol').AsString, DoGridRows(DoField(FTrades,
          'FGrid').AsObject), DoProp(DoField(FWatch, 'FRows').AsObject,
          'Count').AsInteger, FEntry.Symbol, FData]));
      end;
  end;
end;

{ 2. command palette Ctrl+K, "ETH", ETH/USDT: the linked panels follow }

procedure TsgcTraderUITest.DoFlow2;
var
  i: Integer;
  vLast: Double;
begin
  case FStep of
    0:
      begin
        DoFindPanels;
        if not DoCommandKey(CS_TRADER_CMD_PALETTE) then
        begin
          DoFail('the palette command has no shortcut');
          Exit;
        end;
        DoNext(10000);
      end;
    1:
      begin
        if not DoWait(DoPaletteOpen, 'the palette after Ctrl+K') then
          Exit;
        DoType(DoPalette.Popup.Edit, 'ETH');
        DoNext(8000);
      end;
    2:
      begin
        // the spot ETH/USDT of the palette symbols, ranked first (exact
        // base, USDT quote); no other way to the symbol is accepted
        i := DoResultIndex('ETH/USDT');
        if i < 0 then
        begin
          if GetTickCount64 > FDeadline then
            DoFail('no ETH/USDT in the palette results for "' +
              DoPalette.Popup.Edit.Text + '": ' + DoResultsText);
          Exit;
        end;
        if i <> 0 then
        begin
          DoFail(Format('ETH/USDT is palette result %d, not the first: %s',
            [i, DoResultsText]));
          Exit;
        end;
        DoShot(FDir + '\uitest_palette_symbols.png');
        FText := DoPalette.Model.Results[i].Caption;
        if not DoPick(i) then
        begin
          DoFail('the arrow keys did not select ' + FText);
          Exit;
        end;
        DoNext(30000);
      end;
    3:
      begin
        DoFindPanels;
        vLast := DoFloat(FChart, 'FLastPrice');
        if not DoWait((FChart.Symbol = 'ETH/USDT') and
          (FBook.Symbol = 'ETH/USDT') and (FEntry.Symbol = 'ETH/USDT') and
          DoBool(FChart, 'FHasInstrument') and (vLast > 0) and
          (vLast < FFirstLast * 0.5) and DoBool(FBook, 'FHasBook') and
          (DoOrd(FBook, 'FBidCount') > 0) and DoBool(FEntry, 'FHasInstrument'),
          Format('ETH/USDT in the panels: chart=%s last=%s book=%s entry=%s',
          [FChart.Symbol, DoNum(vLast), FBook.Symbol, FEntry.Symbol])) then
          Exit;
        FData := Format('picked "%s", palette closed=%s, chart=%s last=%s ' +
          'bars=%d book=%s bids=%d entry=%s',
          [FText, BoolToStr(not DoPalette.Visible, True), FChart.Symbol,
          DoNum(vLast), DoBarCount(FChart), FBook.Symbol,
          DoOrd(FBook, 'FBidCount'), FEntry.Symbol]);
        DoPass(FData);
      end;
  end;
end;

{ 3. chart: 5m and 1h through the toolbar, RSI through the picker }

procedure TsgcTraderUITest.DoFlow3;
var
  oBar, oKinds, oActions: TsgcVCLToolbar;
  oPicker: TObject;
  oIndicators: TsgcTraderChartIndicatorList;
  oRemove: TObject;
  i: Integer;
  vStep: Double;
begin
  oBar := DoField(FChart, 'FToolbar').AsObject as TsgcVCLToolbar;
  oIndicators := DoField(FChart, 'FIndicators')
    .AsObject as TsgcTraderChartIndicatorList;
  case FStep of
    0:
      begin
        i := DoItemOf(oBar, '5m');
        if i < 0 then
        begin
          DoFail('no 5m item: ' + DoCaptions(oBar));
          Exit;
        end;
        FText := DoField(FChart, 'FInterval').ToString;
        FData := 'from ' + FText;
        oBar.ClickItem(i);
        DoNext(30000);
      end;
    1:
      begin
        vStep := DoBarStep(FChart);
        if not DoWait((DoField(FChart, 'FInterval').ToString <> FText) and
          (vStep > 0), '5m candles') then
          Exit;
        FValue := vStep;
        FText := DoField(FChart, 'FInterval').ToString;
        FData := FData + ' 5m: ' + FText + ' bars=' +
          IntToStr(DoBarCount(FChart)) + ' step=' + DoNum(vStep);
        i := DoItemOf(oBar, '1h');
        if i < 0 then
        begin
          DoFail('no 1h item: ' + DoCaptions(oBar));
          Exit;
        end;
        oBar.ClickItem(i);
        DoNext(30000);
      end;
    2:
      begin
        vStep := DoBarStep(FChart);
        if not DoWait((DoField(FChart, 'FInterval').ToString <> FText) and
          (vStep > 0) and (Abs(vStep / FValue - 12) < 0.001), '1h candles') then
          Exit;
        FData := FData + ' 1h: ' + DoField(FChart, 'FInterval').ToString +
          ' bars=' + IntToStr(DoBarCount(FChart)) + ' step=' + DoNum(vStep);
        FCount := oIndicators.Count;
        // the indicators item shows "fx"
        i := DoItemOf(oBar, 'fx');
        if i < 0 then
        begin
          DoFail('no Indicators item: ' + DoCaptions(oBar));
          Exit;
        end;
        oBar.ClickItem(i);
        DoNext(10000);
      end;
    3:
      begin
        oPicker := DoField(FChart, 'FPicker').AsObject;
        if not DoWait((oPicker is TForm) and TForm(oPicker).Visible,
          'the indicator picker') then
          Exit;
        oKinds := DoField(oPicker, 'FKinds').AsObject as TsgcVCLToolbar;
        oActions := DoField(oPicker, 'FActions').AsObject as TsgcVCLToolbar;
        i := DoItemOf(oKinds, 'RSI');
        if i < 0 then
        begin
          DoFail('no RSI kind: ' + DoCaptions(oKinds));
          Exit;
        end;
        oKinds.ClickItem(i);
        i := DoItemOf(oActions, 'Add');
        if i < 0 then
        begin
          DoFail('no Add action: ' + DoCaptions(oActions));
          Exit;
        end;
        oActions.ClickItem(i);
        DoNext(15000);
      end;
    4:
      begin
        if not DoWait(oIndicators.Count = FCount + 1, 'the RSI indicator') then
          Exit;
        if DoField(oIndicators.Items[FCount], 'FPane').AsObject = nil then
        begin
          DoFail('the RSI indicator has no pane');
          Exit;
        end;
        FData := FData + ' indicators ' + IntToStr(FCount) + '->' +
          IntToStr(oIndicators.Count) + ' (pane ' +
          DoField(oIndicators.Items[FCount], 'FPane').AsObject.ClassName +
          ', picker closed=' +
          BoolToStr(not TForm(DoField(FChart, 'FPicker').AsObject).Visible,
          True) + ')';
        // the x of the legend removes the indicator
        oRemove := DoField(oIndicators.Items[FCount], 'FRemove').AsObject;
        TsgcTraderUITestControl(oRemove).Click;
        DoNext(10000);
      end;
    5:
      begin
        if not DoWait(oIndicators.Count = FCount, 'the RSI removed') then
          Exit;
        DoPass(FData + ' -> ' + IntToStr(oIndicators.Count) + ' after remove');
      end;
  end;
end;

{ 4. limit buy 5 % below the last price, confirm Yes, then cancel }

procedure TsgcTraderUITest.DoFlow4;
var
  oBar: TsgcVCLToolbar;
  oGrid: TsgcVCLGrid;
  oBook: TObject;
  oBox: TWinControl;
  r, c, vFollow, vHooks: Integer;
begin
  case FStep of
    0:
      begin
        DoFindPanels;
        FCount := DoOrderCount;
        FCount2 := DoOrderLines;
        oBar := DoField(FEntry, 'FTypeBar').AsObject as TsgcVCLToolbar;
        r := DoItemOf(oBar, 'Limit');
        if r < 0 then
        begin
          DoFail('no Limit type: ' + DoCaptions(oBar));
          Exit;
        end;
        oBar.ClickItem(r);
        DoNext(5000);
      end;
    1:
      begin
        if not DoWait(DoOrd(FEntry, 'FOrderType') = Ord(totLimit),
          'the Limit type') then
          Exit;
        // a follow mode would move the typed price: its label turns it off
        vFollow := DoOrd(FEntry, 'FFollow');
        if vFollow > 0 then
        begin
          oBox := TWinControl(DoField(FEntry, 'FFollowBox').AsObject);
          FText := Copy(DoField(FEntry, 'FFollow').ToString, 4, MaxInt);
          for r := 0 to oBox.ControlCount - 1 do
            if (oBox.Controls[r] is TLabel) and
              SameText(TLabel(oBox.Controls[r]).Caption, FText) then
              TsgcTraderUITestControl(oBox.Controls[r]).Click;
        end;
        FData := 'follow=' + IntToStr(vFollow) + '->' +
          IntToStr(DoOrd(FEntry, 'FFollow'));
        DoSetLimitPrice(0.95);
        DoNext(5000);
      end;
    2:
      begin
        // the typed price is still there one tick later
        if not DoWait(Abs(DoNumber(DoProp(DoField(FEntry, 'FPrice').AsObject,
          'Value')) - FValue) < 0.000001, 'the typed price') then
          Exit;
        vHooks := GHookCount;
        GAnswer := mrYes;
        DoClickBuy;
        FData := FData + ' confirm dialogs=' + IntToStr(GHookCount - vHooks) +
          ' message="' + TLabel(DoField(FEntry, 'FMessage').AsObject)
          .Caption + '"';
        DoNext(20000);
      end;
    3:
      begin
        FCid := DoNewOrderId;
        if not DoWait((FCid <> '') and (DoOrderCount = FCount + 1) and
          (DoOrderLines = FCount2 + 1) and (DoAccountRow(FCid) >= 0),
          Format('the order: chart orders %d->%d lines %d->%d',
          [FCount, DoOrderCount, FCount2, DoOrderLines])) then
          Exit;
        FData := FData + ' order ' + FCid + ' chart orders ' + IntToStr(FCount)
          + '->' + IntToStr(DoOrderCount) + ' lines ' + IntToStr(FCount2) + '->'
          + IntToStr(DoOrderLines) + ' account row=' +
          IntToStr(DoAccountRow(FCid));
        DoShot(FDir + '\uitest_order_line.png');
        // the open orders tab of the account, then the cancel cell
        oBook := DoField(FAccount, 'FBook').AsObject;
        DoSetProp(oBook, 'ActivePageIndex',
          TValue.From<Integer>(Ord(aatOrders)));
        oGrid := DoAccountGrid(FCid, r);
        c := -1;
        if oGrid <> nil then
          c := DoActionColumn(oGrid);
        if c < 0 then
        begin
          DoFail('no action column in the open orders tab');
          Exit;
        end;
        vHooks := GHookCount;
        GAnswer := mrYes;
        oGrid.OnCellClick(oGrid, r, c);
        FData := FData + ' cancel confirm dialogs=' +
          IntToStr(GHookCount - vHooks);
        DoNext(20000);
      end;
    4:
      begin
        if not DoWait((DoOrderCount = FCount) and (DoOrderLines = FCount2) and
          (DoAccountRow(FCid) < 0), 'the cancel') then
          Exit;
        DoPass(FData + ' after cancel: chart orders=' + IntToStr(DoOrderCount) +
          ' lines=' + IntToStr(DoOrderLines) + ' account row=' +
          IntToStr(DoAccountRow(FCid)));
      end;
  end;
end;

{ 5. the chart menu "Buy limit @ price" prefills the order entry }

procedure TsgcTraderUITest.DoFlow5;
var
  oView: TWinControl;
  oMenu: TPopupMenu;
  vLast, vBest, vPrice: Double;
  Y, vY: Integer;
begin
  case FStep of
    0:
      begin
        DoFindPanels;
        FCount := DoOrderCount;
        oView := TWinControl(DoField(FChart, 'FView').AsObject);
        vLast := DoFloat(FChart, 'FLastPrice');
        vBest := 0;
        vY := -1;
        // the right click menu of the plot at the row nearest 97 % of last
        Y := 0;
        while Y < oView.Height do
        begin
          if TsgcTraderUITestChart(FChart).PreparePlotMenu(oView.Width div 2, Y)
          then
          begin
            oMenu := TsgcTraderUITestChart(FChart).PlotMenu;
            vPrice := DoPriceOf(oMenu.Items[0].Caption);
            if oMenu.Items[0].Enabled and
              ((vY < 0) or (Abs(vPrice - vLast * 0.97) < Abs(vBest - vLast *
              0.97))) then
            begin
              vY := Y;
              vBest := vPrice;
            end;
          end;
          Inc(Y, 2);
        end;
        if (vY < 0) or not TsgcTraderUITestChart(FChart)
          .PreparePlotMenu(oView.Width div 2, vY) then
        begin
          DoFail('no plot menu over the chart view');
          Exit;
        end;
        oMenu := TsgcTraderUITestChart(FChart).PlotMenu;
        FText := oMenu.Items[0].Caption;
        FValue := DoPriceOf(FText);
        if not ContainsText(FText, 'Buy limit') then
        begin
          DoFail('the first menu item is "' + FText + '"');
          Exit;
        end;
        oMenu.Items[0].Click;
        DoNext(5000);
      end;
    1:
      begin
        vPrice := DoNumber(DoProp(DoField(FEntry, 'FPrice').AsObject, 'Value'));
        if not DoWait((DoOrd(FEntry, 'FSide') = Ord(tsBuy)) and
          (DoOrd(FEntry, 'FOrderType') = Ord(totLimit)) and
          (Abs(vPrice - FValue) < FValue * 0.000001),
          Format('the prefill: ' + 'side=%s type=%s price=%s',
          [DoField(FEntry, 'FSide').ToString, DoField(FEntry, 'FOrderType')
          .ToString, DoNum(vPrice)])) then
          Exit;
        FData := Format('menu "%s" -> entry side=%s type=%s price=%s',
          [FText, DoField(FEntry, 'FSide').ToString,
          DoField(FEntry, 'FOrderType').ToString, DoNum(vPrice)]);
        FMark := GetTickCount64 + 2000;
        DoNext(10000);
      end;
    2:
      begin
        // nothing is submitted: no new order after 2 s
        if GetTickCount64 < FMark then
          Exit;
        if DoOrderCount <> FCount then
        begin
          DoFail('an order was sent: ' + IntToStr(FCount) + '->' +
            IntToStr(DoOrderCount));
          Exit;
        end;
        DoPass(FData + ', open orders still ' + IntToStr(DoOrderCount));
      end;
  end;
end;

{ 6. workspace Scalper and back to Classic through the palette }

procedure TsgcTraderUITest.DoFlow6;

  function DoPreset: string;
  begin
    Result := DoField(DoMain, 'FPreset').ToString;
  end;

var
  i: Integer;
  vName: string;
begin
  if FStep <= 3 then
    vName := 'Scalper'
  else
    vName := 'Classic';
  case FStep of
    0:
      begin
        FCount := DoPanelCount;
        FData := 'from ' + DoPreset + ' panels=' + IntToStr(FCount);
        DoCommandKey(CS_TRADER_CMD_PALETTE);
        DoNext(10000);
      end;
    1, 4:
      begin
        if not DoWait(DoPaletteOpen, 'the palette') then
          Exit;
        DoType(DoPalette.Popup.Edit, vName);
        DoNext(10000);
      end;
    2, 5:
      begin
        i := DoResultIndex('Workspace: ' + vName);
        if not DoWait(i >= 0, 'Workspace: ' + vName + ' in ' + DoResultsText)
        then
          Exit;
        if not DoPick(i) then
        begin
          DoFail('the arrow keys did not select Workspace: ' + vName);
          Exit;
        end;
        DoNext(20000);
      end;
    3:
      begin
        if not DoWait(SameText(DoPreset, 'tpScalper'), 'the Scalper preset')
        then
          Exit;
        FData := FData + ' -> ' + DoPreset + ' panels=' +
          IntToStr(DoPanelCount);
        DoCommandKey(CS_TRADER_CMD_PALETTE);
        DoNext(10000);
      end;
    6:
      begin
        DoFindPanels;
        if not DoWait(SameText(DoPreset, 'tpClassic') and
          (DoPanelCount = FCount) and (FChart <> nil) and DoBool(FChart,
          'FHasInstrument') and (DoBarCount(FChart) > 0),
          'the Classic preset with data') then
          Exit;
        DoPass(FData + ' -> ' + DoPreset + ' panels=' + IntToStr(DoPanelCount) +
          ' chart=' + FChart.Symbol + ' bars=' + IntToStr(DoBarCount(FChart)));
      end;
  end;
end;

{ 7. settings: theme light through the dialog, then dark again }

procedure TsgcTraderUITest.DoFlow7;
var
  oDialog: TForm;
  oButtons: TsgcVCLToolbar;
  vDark: Boolean;
begin
  vDark := DoBool(DoMain, 'FDark');
  case FStep of
    0, 3:
      begin
        if FStep = 0 then
          FData := 'dark=' + BoolToStr(vDark, True) + ' color=$' +
            IntToHex(ColorToRGB(DoMain.Color), 6);
        DoOpenSettings;
        DoNext(15000);
      end;
    1, 4:
      begin
        oDialog := DoSettingsDialog;
        if not DoWait(oDialog <> nil, 'the settings dialog') then
          Exit;
        // Dark is item 0, Light item 1
        DoSetProp(DoField(oDialog, 'FTheme').AsObject, 'ItemIndex',
          TValue.From<Integer>(IfThen(FStep = 1, 1, 0)));
        oButtons := DoField(oDialog, 'FButtons').AsObject as TsgcVCLToolbar;
        if DoItemOf(oButtons, 'OK') < 0 then
        begin
          DoFail('no OK button: ' + DoCaptions(oButtons));
          Exit;
        end;
        oButtons.ClickItem(DoItemOf(oButtons, 'OK'));
        DoNext(15000);
      end;
    2:
      begin
        if not DoWait(not vDark and (DoSettingsDialog = nil), 'the light theme')
        then
          Exit;
        FData := FData + ' -> dark=' + BoolToStr(vDark, True) + ' color=$' +
          IntToHex(ColorToRGB(DoMain.Color), 6);
        FText := IntToHex(ColorToRGB(DoMain.Color), 6);
        DoShot(FDir + '\uitest_light.png');
        FStep := 3;
        DoOpenSettings;
        DoNext(15000);
      end;
    5:
      begin
        if not DoWait(vDark and (DoSettingsDialog = nil), 'the dark theme') then
          Exit;
        if IntToHex(ColorToRGB(DoMain.Color), 6) = FText then
        begin
          DoFail('the window colour did not change back');
          Exit;
        end;
        DoPass(FData + ' -> dark=' + BoolToStr(vDark, True) + ' color=$' +
          IntToHex(ColorToRGB(DoMain.Color), 6));
      end;
  end;
end;

{ 8. lock trading Ctrl+Shift+L, a refused submit, unlock }

procedure TsgcTraderUITest.DoFlow8;
var
  vStatus: TsgcTraderHubStatus;
  vVersion, vMs: Int64;
  vLocked: Boolean;
  vMessage: string;
  i: Integer;
begin
  DoFindPanels;
  vVersion := 0;
  vLocked := FChart.Hub.TryReadStatus(FChart.BrokerKey, vVersion, vStatus) and
    vStatus.TradingLocked;
  case FStep of
    0:
      begin
        FCount := DoOrderCount;
        GAnswer := mrYes;
        if not DoCommandKey(CS_TRADER_CMD_LOCK) then
        begin
          DoFail('the lock command has no shortcut');
          Exit;
        end;
        DoNext(15000);
      end;
    1:
      begin
        if not DoWait(vLocked and (Pos('(Trading locked)', DoStatusText) > 0),
          'the lock, status="' + DoStatusText + '"') then
          Exit;
        FData := 'status="' + DoStatusText + '"';
        DoSetLimitPrice(0.95);
        DoClickBuy;
        FMark := GetTickCount64 + 3000;
        DoNext(15000);
      end;
    2:
      begin
        if GetTickCount64 < FMark then
          Exit;
        if DoOrderCount <> FCount then
        begin
          DoFail('the locked submit sent an order');
          Exit;
        end;
        FData := FData + ' submit refused (orders still ' +
          IntToStr(DoOrderCount) + ', message="' +
          TLabel(DoField(FEntry, 'FMessage').AsObject).Caption + '")';
        if DoCommandKey(CS_TRADER_CMD_UNLOCK) then
          FStep := 5
        else
        begin
          // no unlock shortcut: the palette
          DoCommandKey(CS_TRADER_CMD_PALETTE);
          FStep := 2;
        end;
        DoNext(15000);
      end;
    3:
      begin
        if not DoWait(DoPaletteOpen, 'the palette') then
          Exit;
        DoType(DoPalette.Popup.Edit, 'Unlock');
        DoNext(10000);
      end;
    4:
      begin
        i := DoResultIndex('Unlock');
        if not DoWait(i >= 0, 'Unlock in ' + DoResultsText) then
          Exit;
        DoPick(i);
        DoNext(15000);
      end;
    5, 6:
      begin
        if not DoWait(not vLocked and (Pos('(Trading locked)', DoStatusText)
          = 0), 'the unlock') then
          Exit;
        FData := FData + ' -> unlocked, status="' + DoStatusText + '"';
        FStep := 6;
        DoNext(3000);
      end;
    7:
      begin
        // the refusal was caused by the lock: it goes with the lock on the
        // next frame tick, long before its 15 s timeout
        vMessage := TLabel(DoField(FEntry, 'FMessage').AsObject).Caption;
        if not DoWait(vMessage = '', 'the lock refusal to clear, message="' +
          vMessage + '"') then
          Exit;
        // FMark is the refused send plus 3000
        vMs := Int64(GetTickCount64 - FMark) + 3000;
        DoShotOf(FEntry, nil, FDir + '\uitest_entry_after_unlock.png');
        if vMs >= 15000 then
          DoFail(Format('the lock refusal cleared only by its timeout, %d ms ' +
            'after the refused send', [vMs]))
        else
          DoPass(FData + Format(', message cleared %d ms after the refused ' +
            'send', [vMs]));
      end;
  end;
end;

{ 9. exit: the run script checks the exit code, the leak report and the log }

procedure TsgcTraderUITest.DoFlow9;
begin
  FLines.Add(Format('confirm dialogs answered by the hook=%d', [GHookCount]));
  FLines.Add('driver: close posted');
  // past the last flow: the timer stops
  FFlow := High(CS_UITEST_FLOWS) + 1;
  DoSave;
  // the run script waits for this marker, it never reads the results
  // file while the app runs
  FileClose(FileCreate(FDir + '\uitest_closing.txt'));
  PostMessage(DoMain.Handle, WM_CLOSE, 0, 0);
end;

{ 10. hide: the Auto Hide item of the panel menu on every docked tool panel
  (the chart document stays on screen). After CS_UITEST_RELEASE_MS off
  screen the hidden panels release their market data subscriptions, which
  the hub count shows; shown again, they acquire them on their first frame.
  Runs after flow 8, before flows 12, 13 and 9, which closes the app. }

procedure TsgcTraderUITest.DoShowHidden;
var
  oDock: TsgcVCLDockManager;
  i: Integer;
begin
  oDock := TsgcVCLDockManager(DoField(DoMain, 'FDock').AsObject);
  for i := 0 to High(FHidden) do
    oDock.Model.SetAutoHide(FHidden[i], False);
end;

procedure TsgcTraderUITest.DoFlow10;

  function DoHub: TsgcTraderHub;
  begin
    Result := FChart.Hub;
  end;

  function DoPanelOf(aItem: TsgcDockPanel): TsgcTraderUITestPanel;
  begin
    Result := TsgcTraderUITestPanel(aItem.Control);
  end;

// the hidden panels, or with aKept only those that keep their market data
  function DoNames(aKept: Boolean): string;
  var
    i: Integer;
  begin
    Result := '';
    for i := 0 to High(FHidden) do
      if not aKept or not DoBool(DoPanelOf(FHidden[i]), 'FDataReleased') then
      begin
        if Result <> '' then
          Result := Result + ',';
        Result := Result + FHidden[i].Name;
      end;
  end;

  function DoAllShown: Boolean;
  var
    i: Integer;
  begin
    Result := True;
    for i := 0 to High(FHidden) do
      if not DoPanelOf(FHidden[i]).IsOnScreen then
        Exit(False);
  end;

var
  oDock: TsgcVCLDockManager;
  oItem: TsgcDockPanel;
  i, vNow: Integer;
  vMissing: string;
begin
  case FStep of
    0:
      begin
        DoFindPanels;
        vMissing := DoMissingData;
        if not DoWait(vMissing = '', 'data in every panel before hiding: ' +
          vMissing) then
          Exit;
        FCount := DoHub.SubscriptionCount;
        FCount2 := DoHub.SubscriptionCount(FChart.BrokerKey);
        oDock := TsgcVCLDockManager(DoField(DoMain, 'FDock').AsObject);
        FHidden := nil;
        for i := 0 to oDock.Panels.Count - 1 do
        begin
          oItem := oDock.Panels[i];
          if oItem.Visible and (oItem.State = dpsDocked) and
            (oItem.Control is TsgcTraderPanel) then
            oDock.Model.SetAutoHide(oItem, True);
        end;
        for i := 0 to oDock.Panels.Count - 1 do
        begin
          oItem := oDock.Panels[i];
          if (oItem.State = dpsAutoHide) and (oItem.Control is TsgcTraderPanel)
          then
            FHidden := FHidden + [oItem];
        end;
        if Length(FHidden) = 0 then
        begin
          DoFail('no panel could be auto hidden');
          Exit;
        end;
        FHideText := Format('subs=%d (%s=%d), auto hidden %d panels (%s)',
          [FCount, FChart.BrokerKey, FCount2, Length(FHidden), DoNames(False)]);
        FMark := GetTickCount64;
        DoNext(CS_UITEST_RELEASE_MS + 3000);
      end;
    1:
      begin
        vNow := DoHub.SubscriptionCount;
        if not DoWait((vNow < FCount) and (DoNames(True) = ''),
          Format('the release of the hidden panels: subs=%d of %d, kept by %s',
          [vNow, FCount, DoNames(True)])) then
          Exit;
        FHideText := FHideText + Format(' -> subs=%d (%s=%d) after %d ms',
          [vNow, FChart.BrokerKey, DoHub.SubscriptionCount(FChart.BrokerKey),
          Int64(GetTickCount64 - FMark)]);
        DoShowHidden;
        FMark := GetTickCount64;
        DoNext(2000);
      end;
    2:
      begin
        vNow := DoHub.SubscriptionCount;
        vMissing := DoMissingData;
        if not DoWait((vNow = FCount) and DoAllShown and (vMissing = ''),
          Format('the panels shown again: subs=%d of %d, missing data: %s',
          [vNow, FCount, vMissing])) then
          Exit;
        DoPass(FHideText + Format(' -> shown, subs=%d (%s=%d) with data ' +
          'after %d ms', [vNow, FChart.BrokerKey,
          DoHub.SubscriptionCount(FChart.BrokerKey),
          Int64(GetTickCount64 - FMark)]));
      end;
  end;
end;

{ 11. chart toolbar at the default window size and the default workspace
  (runs right after flow 1): no button in the overflow menu (the state label
  alone may go there, reported as a note), the last button inside the
  toolbar }

procedure TsgcTraderUITest.DoFlow11;
var
  oBar: TsgcVCLToolbar;
  oItem: TsgcToolbarItem;
  i, vLast, vRight, vLimit: Integer;
  vTypes, vTypeHint, vOver, vBad: string;
begin
  DoFindPanels;
  oBar := DoField(FChart, 'FToolbar').AsObject as TsgcVCLToolbar;
  vTypes := '';
  vLast := -1;
  for i := 0 to oBar.Items.Count - 1 do
  begin
    oItem := TsgcToolbarItem(oBar.Items.Items[i]);
    // the chart type toggles are group 2
    if oItem.GroupIndex = 2 then
    begin
      vTypes := vTypes + '"' + oItem.Caption + '" ';
      vTypeHint := oItem.Hint;
    end;
    // the drawing tools, the last toggles, end the buttons
    if oItem.Kind = tikToggle then
      vLast := i;
  end;
  vOver := '';
  vBad := '';
  for i := 0 to oBar.Model.OverflowCount - 1 do
  begin
    oItem := oBar.Model.OverflowItem[i];
    vOver := vOver + '"' + oItem.Caption + '" ';
    if oItem.Kind in [tikButton, tikToggle, tikDropdown] then
      vBad := vBad + '"' + oItem.Caption + '" ';
  end;
  vRight := oBar.ItemRect(vLast).Right;
  vLimit := oBar.ClientWidth;
  if oBar.Model.HasOverflow then
    vLimit := oBar.OverflowRect.Left;
  FData := Format('window=%dx%d state=%d chart panel=%dx%d toolbar width=%d ' +
    'items=%d types %s(last type hint "%s") last button "%s" right=%d ' +
    'limit=%d overflow=%s count=%d %s', [DoMain.Width, DoMain.Height,
    Ord(DoMain.WindowState), FChart.Width, FChart.Height, oBar.ClientWidth,
    oBar.Items.Count, vTypes, vTypeHint, TsgcToolbarItem(oBar.Items.Items[vLast]
    ).Caption, vRight, vLimit, BoolToStr(oBar.Model.HasOverflow, True),
    oBar.Model.OverflowCount, vOver]);
  DoShotOf(FChart, nil, FDir + '\uitest_chart_toolbar.png');
  if (vBad <> '') or (vRight > vLimit) then
    DoFail('chart toolbar buttons in the overflow menu (' + vBad +
      ') or clipped')
  else if oBar.Model.HasOverflow then
    DoPass(FData + ' note: only the state label in the overflow menu')
  else
    DoPass(FData);
end;

{ 12. Settings, Brokers page: the Broker field of a new profile (Add...) is
  a drop-down of the ids of sgcTraderHubBrokerIds; a profile whose id is not
  in that list (an older or hand-edited settings file) still shows its id
  (Edit of a profile added for the test; Cancel discards it) }

procedure TsgcTraderUITest.DoFlow12;
var
  oDialog, oBroker: TForm;
  oBar: TsgcVCLToolbar;
  oEdit: TsgcVCLLookupEdit;
  oGrid: TsgcVCLGrid;
  oPopup: TWinControl;
  i, vIndex: Integer;
  vProfile: TsgcTraderBrokerProfile;
  vSecret: TsgcTraderApiSecret;
  vExpected: string;
  vEvent: TNotifyEvent;
begin
  oDialog := DoSettingsDialog;
  oBroker := DoBrokerDialog;
  oEdit := nil;
  if oBroker <> nil then
    oEdit := DoField(oBroker, 'FBroker').AsObject as TsgcVCLLookupEdit;
  case FStep of
    0:
      begin
        DoOpenSettings;
        DoNext(15000);
      end;
    1:
      begin
        if not DoWait(oDialog <> nil, 'the settings dialog') then
          Exit;
        TsgcTraderSettingsDialog(oDialog).SelectPage(tspBrokers);
        oBar := DoFindBar(oDialog, 'Add...');
        if oBar = nil then
        begin
          DoFail('no Add... button on the Brokers page');
          Exit;
        end;
        vIndex := DoItemOf(oBar, 'Add...');
        // the broker dialog is modal: the click runs outside this timer event
        TThread.ForceQueue(nil, procedure
          begin
            oBar.ClickItem(vIndex);
          end);
        DoNext(15000);
      end;
    2:
      begin
        if not DoWait((oEdit <> nil) and oEdit.Showing,
          'the Add broker profile dialog') then
          Exit;
        vExpected := '';
        for i := 0 to High(sgcTraderHubBrokerIds) do
        begin
          if i > 0 then
            vExpected := vExpected + ',';
          vExpected := vExpected + sgcTraderHubBrokerIds[i];
        end;
        FText := '';
        for i := 0 to oEdit.Items.Count - 1 do
        begin
          if i > 0 then
            FText := FText + ',';
          FText := FText + oEdit.Items[i];
        end;
        FData := Format('Add: %d ids "%s" pick only=%s',
          [oEdit.Items.Count, FText, BoolToStr(oEdit.PickOnly, True)]);
        if FText <> vExpected then
        begin
          DoFail('the Broker drop-down lists "' + FText + '", expected "' +
            vExpected + '"');
          Exit;
        end;
        oEdit.DroppedDown := True;
        FMark := GetTickCount64 + 1000;
        DoNext(10000);
      end;
    3:
      begin
        if GetTickCount64 < FMark then
          Exit;
        oPopup := nil;
        if oEdit.DroppedDown and (TObject(oEdit.Popup) is TWinControl) and
          TWinControl(oEdit.Popup).HandleAllocated and TWinControl(oEdit.Popup).Visible
        then
          oPopup := TWinControl(oEdit.Popup);
        FData := FData + ', dropped down=' + BoolToStr(oPopup <> nil, True);
        DoShotOf(oBroker, oPopup, FDir + '\uitest_settings_brokers.png');
        oEdit.DroppedDown := False;
        oBroker.ModalResult := mrCancel;
        DoNext(10000);
      end;
    4:
      begin
        if not DoWait(oBroker = nil, 'the Add dialog to close') then
          Exit;
        vProfile.Broker := CS_UITEST_OLD_BROKER;
        vProfile.Profile := 'main';
        vProfile.Testnet := True;
        vSecret := Default (TsgcTraderApiSecret);
        FCount := TsgcTraderSettingsDialog(oDialog).StoreProfile(-1, vProfile,
          vSecret, False);
        oGrid := DoField(oDialog, 'FBrokerGrid').AsObject as TsgcVCLGrid;
        TsgcTraderUITestGrid(oGrid).SelectCell(FCount, 0);
        if oGrid.SelectedKey <> IntToStr(FCount) then
        begin
          DoFail(Format('profile %d not selected in the grid, key "%s"',
            [FCount, oGrid.SelectedKey]));
          Exit;
        end;
        // a double click on the row opens the modal Edit dialog
        vEvent := TsgcTraderUITestGrid(oGrid).OnDblClick;
        TThread.ForceQueue(nil, procedure
          begin
            if Assigned(vEvent) then
              vEvent(oGrid);
          end);
        DoNext(15000);
      end;
    5:
      begin
        if not DoWait((oEdit <> nil) and oEdit.Showing,
          'the Edit broker profile dialog') then
          Exit;
        FData := FData + Format('; Edit of "%s": text="%s" key="%s" ' +
          'listed=%s enabled=%s ids=%d', [CS_UITEST_OLD_BROKER, oEdit.Text,
          oEdit.KeyValue, BoolToStr(oEdit.Items.IndexOf(CS_UITEST_OLD_BROKER) >=
          0, True), BoolToStr(oEdit.Enabled, True), oEdit.Items.Count]);
        DoShotOf(oBroker, nil, FDir + '\uitest_settings_brokers_unknown.png');
        if (oEdit.Text <> CS_UITEST_OLD_BROKER) or
          (oEdit.KeyValue <> CS_UITEST_OLD_BROKER) then
        begin
          DoFail('the broker id that is not in the list does not show');
          Exit;
        end;
        oBroker.ModalResult := mrCancel;
        DoNext(10000);
      end;
    6:
      begin
        if not DoWait(oBroker = nil, 'the Edit dialog to close') then
          Exit;
        // Cancel discards the profile added for the test
        oBar := DoField(oDialog, 'FButtons').AsObject as TsgcVCLToolbar;
        if DoItemOf(oBar, 'Cancel') < 0 then
        begin
          DoFail('no Cancel button: ' + DoCaptions(oBar));
          Exit;
        end;
        oBar.ClickItem(DoItemOf(oBar, 'Cancel'));
        DoNext(15000);
      end;
    7:
      begin
        if not DoWait(oDialog = nil, 'the settings dialog to close') then
          Exit;
        DoPass(FData);
      end;
  end;
end;

{ 13. command palette filtered to "Trading": Buy at ask, Sell at bid,
  Cancel all orders and Flatten position are listed in the Trading category
  with no shortcut, and enabled on the live paper broker with trading not
  locked. They are never executed }

procedure TsgcTraderUITest.DoFlow13;
const
  CS_IDS: array [0 .. 3] of string = (CS_TRADER_CMD_BUY_ASK,
    CS_TRADER_CMD_SELL_BID, CS_TRADER_CMD_CANCEL_ALL, CS_TRADER_CMD_FLATTEN);
var
  i, r: Integer;
  oCommand: TsgcTraderCommand;
  oResult: TsgcCommandPaletteResult;
  vStatus: TsgcTraderHubStatus;
  vVersion: Int64;
  vBad: string;
begin
  case FStep of
    0:
      begin
        if not DoCommandKey(CS_TRADER_CMD_PALETTE) then
        begin
          DoFail('the palette command has no shortcut');
          Exit;
        end;
        DoNext(10000);
      end;
    1:
      begin
        if not DoWait(DoPaletteOpen, 'the palette after Ctrl+K') then
          Exit;
        DoType(DoPalette.Popup.Edit, 'Trading');
        DoNext(8000);
      end;
    2:
      begin
        vBad := '';
        for i := Low(CS_IDS) to High(CS_IDS) do
          if DoResultIndex(DoCommands.Find(CS_IDS[i]).Caption) < 0 then
            vBad := vBad + DoCommands.Find(CS_IDS[i]).Caption + ' ';
        if not DoWait(vBad = '', 'the trading commands in the palette ' +
          'results, missing ' + vBad + 'in ' + DoResultsText) then
          Exit;
        DoFindPanels;
        vVersion := 0;
        FData := 'locked=?';
        if FChart.Hub.TryReadStatus(FChart.BrokerKey, vVersion, vStatus) then
          FData := 'locked=' + BoolToStr(vStatus.TradingLocked, True);
        FData := FData + ' status="' + DoStatusText + '"';
        for i := Low(CS_IDS) to High(CS_IDS) do
        begin
          oCommand := DoCommands.Find(CS_IDS[i]);
          r := DoResultIndex(oCommand.Caption);
          oResult := DoPalette.Model.Results[r];
          FData := FData + Format('; "%s" category=%s shortcut="%s" ' +
            'enabled=%s (command %s)', [oResult.Caption, oResult.Info.Category,
            oResult.Info.ShortCutText, BoolToStr(oResult.Info.Enabled, True),
            BoolToStr(oCommand.IsEnabled, True)]);
          if (oResult.Info.Category <> 'Trading') or
            (oResult.Info.ShortCutText <> '') or (oCommand.ShortCut <> 0) or
            not oResult.Info.Enabled or not oCommand.IsEnabled then
            vBad := vBad + oCommand.Caption + ' ';
        end;
        DoShot(FDir + '\uitest_palette_trading.png');
        FText := vBad;
        DoKey(DoPalette.Popup.Edit, VK_ESCAPE);
        DoNext(10000);
      end;
    3:
      begin
        if not DoWait(not DoPalette.Visible, 'the palette to close') then
          Exit;
        if FText <> '' then
          DoFail('not in Trading, with a shortcut or disabled: ' + FText)
        else
          DoPass(FData);
      end;
  end;
end;

initialization

// the uitest build reports leaks: the run script sees the report window
ReportMemoryLeaksOnShutdown := True;
GTest := TsgcTraderUITest.Create;

finalization

FreeAndNil(GTest);

end.
