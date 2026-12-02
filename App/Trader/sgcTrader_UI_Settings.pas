{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Settings;

{$I sgcVer.inc}
// The Settings dialog, modal, with the pages General, Brokers, Trading, Risk
// and Hotkeys. Every change applies on OK; Cancel discards them all, the API
// keys typed included.
// API keys are written to the Windows Credential Manager only
// (TsgcTraderCredentials), never to the settings: a broker profile in the
// settings is the broker id, the profile name and the testnet switch.
// Settings keys:
// ui.theme (dark, light), ui.accent (#RRGGBB, empty = Windows accent),
// ui.frameRate (30, 60), ui.density (compact, comfortable),
// ui.colorPreset (greenRed, blueOrange);
// brokers.count, brokers.p<n>.broker, brokers.p<n>.profile,
// brokers.p<n>.testnet;
// trading.confirm.market, .limit, .stop, .cancelAll, .flatten,
// trading.oneClick (False by default), trading.sizePreset1 to 4 (percent of
// the available balance);
// risk.maxOrderNotional, risk.maxPositionNotional, risk.maxPriceDeviationPct,
// risk.confirmAboveNotional, risk.doubleSubmitWindowMs, risk.tradingLocked;
// hotkeys.<commandId> (TsgcTraderCommands.SaveKeymap).

interface

uses
  Winapi.Windows, System.SysUtils, System.Classes, System.Generics.Collections,
  Vcl.Controls, Vcl.Forms, Vcl.Menus,
  // sgc
  sgcUICore_Theme, sgcUICore_Theme_VCL, sgcEditors_Types, sgcEditors_Layout,
  sgcEditors_VCL_Layout, sgcEditors_VCL_Button, sgcEditors_VCL_Value,
  sgcEditors_RadioGroup, sgcEditors_VCL_RadioGroup, sgcGauges_VCL,
  sgcGrid_Columns, sgcGrid_Data, sgcGrid_VCL, sgcToolbar_Model, sgcToolbar_VCL,
  sgcTrader_Settings, sgcTrader_Credentials, sgcTrader_Risk,
  sgcTrader_UI_Commands;

const
  CS_TRADER_SET_THEME = 'ui.theme';
  CS_TRADER_SET_ACCENT = 'ui.accent';
  CS_TRADER_SET_FRAME_RATE = 'ui.frameRate';
  CS_TRADER_SET_DENSITY = 'ui.density';
  CS_TRADER_SET_COLORS = 'ui.colorPreset';
  CS_TRADER_SET_BROKERS = 'brokers';
  CS_TRADER_SET_CONFIRM = 'trading.confirm.';
  CS_TRADER_SET_ONE_CLICK = 'trading.oneClick';
  CS_TRADER_SET_CHART_ONE_CLICK = 'trading.chartOneClick';
  CS_TRADER_SET_SIZE_PRESET = 'trading.sizePreset';
  CS_TRADER_SET_RISK = 'risk.';

type
  TsgcTraderSettingsPage = (tspGeneral, tspBrokers, tspTrading, tspRisk,
    tspHotkeys);

  TsgcTraderBrokerProfile = record
    Broker: string;
    Profile: string;
    Testnet: Boolean;
  end;

  TsgcTraderBrokerProfiles = TArray<TsgcTraderBrokerProfile>;

  // an API key change waiting for OK
  TsgcTraderPendingSecret = record
    Broker: string;
    Profile: string;
    Secret: TsgcTraderApiSecret;
    Remove: Boolean;
  end;

  TsgcTraderSettingsDialog = class(TForm)
  private
    FSettings: TsgcTraderSettings;
    FCommands: TsgcTraderCommands;
    FCredentials: TsgcTraderCredentials;
    FLayout: TsgcVCLLayoutControl;
    FTabs: TsgcLayoutItem;
    FButtons: TsgcVCLToolbar;
    FError: TsgcLayoutItem;
    // general
    FTheme: TsgcVCLRadioGroup;
    FAccent: TsgcVCLButtonEdit;
    FFrameRate: TsgcVCLRadioGroup;
    FDensity: TsgcVCLRadioGroup;
    FColors: TsgcVCLRadioGroup;
    // brokers
    FProfiles: TList<TsgcTraderBrokerProfile>;
    FPending: TList<TsgcTraderPendingSecret>;
    FBrokerGrid: TsgcVCLGrid;
    // trading
    FConfirm: array [0 .. 4] of TsgcVCLToggleSwitchGauge;
    FOneClick: TsgcVCLToggleSwitchGauge;
    FOneClickLock: Boolean;
    FChartOneClick: TsgcVCLToggleSwitchGauge;
    FSizes: array [0 .. 3] of TsgcVCLSpinEdit;
    // risk
    FMaxOrder: TsgcVCLSpinEdit;
    FMaxPosition: TsgcVCLSpinEdit;
    FConfirmAbove: TsgcVCLSpinEdit;
    FMaxDeviation: TsgcVCLSpinEdit;
    FDoubleSubmit: TsgcVCLSpinEdit;
    FLocked: TsgcVCLToggleSwitchGauge;
    // hotkeys
    FKeys: TArray<TShortCut>;
    FKeyGrid: TsgcVCLGrid;
    FCapture: TsgcVCLButtonEdit;
    FCaptured: TShortCut;
    FKeyState: TsgcLayoutItem;
    function DoNewEdit(const aHint: string): TsgcVCLButtonEdit;
    function DoNewSwitch: TsgcVCLToggleSwitchGauge;
    function DoNewSpin(aInteger: Boolean; aMin, aMax, aIncrement: Double;
      const aUnits: string): TsgcVCLSpinEdit;
    function DoNewRadio(const aCaptions: array of string): TsgcVCLRadioGroup;
    function DoNewToolbar(const aName: string): TsgcVCLToolbar;
    function DoNewGrid(const aName: string): TsgcVCLGrid;
    procedure DoAddButton(aToolbar: TsgcVCLToolbar;
      const aCaption, aHint: string; aTag: Integer);
    function DoAddRow(aControl: TControl; const aCaption: string;
      aGroup: TsgcLayoutItem; aHeight: Integer = 0): TsgcLayoutItem;
    procedure DoBuild;
    procedure DoBuildGeneral(aPage: TsgcLayoutItem);
    procedure DoBuildBrokers(aPage: TsgcLayoutItem);
    procedure DoBuildTrading(aPage: TsgcLayoutItem);
    procedure DoBuildRisk(aPage: TsgcLayoutItem);
    procedure DoBuildHotkeys(aPage: TsgcLayoutItem);
    procedure DoLoad;
    procedure DoShowError(const aText: string);
    procedure DoFillBrokers;
    function DoSelectedProfile: Integer;
    procedure DoEditProfile(aIndex: Integer);
    function DoConfirmOneClick: Boolean;
    procedure DoFillKeys;
    procedure DoUpdateKeyRow(aIndex: Integer);
    function DoKeyStateText(aIndex: Integer): string;
    function DoSelectedCommand: Integer;
    function DoKeyOwner(aShortCut: TShortCut; aExcept: Integer): Integer;
    function DoCapturing: Boolean;
    function DoCaptureKey(aKey: Word; aShift: TShiftState): Boolean;
    procedure DoAssignCaptured(aForce: Boolean);
    procedure DoShowKeyState(const aText: string);
    procedure DoOK;
    procedure OnButtonsItemClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnBrokerBarItemClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnBrokerGridDblClick(Sender: TObject);
    procedure OnOneClickChange(Sender: TObject);
    procedure OnKeyBarItemClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnKeyGridSelection(Sender: TObject);
  protected
    procedure KeyDown(var aKey: Word; aShift: TShiftState); override;
    procedure KeyPress(var aKey: Char); override;
  public
    // not shown: Execute shows it modal, the /shots run modeless
    constructor CreateDialog(aOwner: TComponent; aSettings: TsgcTraderSettings;
      aCommands: TsgcTraderCommands; aCredentials: TsgcTraderCredentials);
    destructor Destroy; override;
  public
    // True on OK: the settings, the keymap of aCommands and the keys are
    // changed (the caller saves the settings file)
    class function Execute(aSettings: TsgcTraderSettings;
      aCommands: TsgcTraderCommands;
      aCredentials: TsgcTraderCredentials): Boolean;
    class function PageCaption(aPage: TsgcTraderSettingsPage): string;
    procedure SelectPage(aPage: TsgcTraderSettingsPage);
    // the Brokers page: adds (aIndex -1) or replaces a profile; aHasSecret
    // queues aSecret for the Credential Manager until OK. Returns the index
    function StoreProfile(aIndex: Integer;
      const aProfile: TsgcTraderBrokerProfile;
      const aSecret: TsgcTraderApiSecret; aHasSecret: Boolean): Integer;
    // removes the profile; its key is deleted on OK
    procedure RemoveProfile(aIndex: Integer);
    function ProfileCount: Integer;
    // the API key column: "Key abcd...wxyz", masked, or "No key"
    function KeyStatus(aIndex: Integer): string;
    // OK: validates, stores the keys, then writes the settings; False with
    // the reason shown on the dialog
    function Apply: Boolean;
  end;

  // 1 to 32 letters, digits, hyphens or underscores
function sgcTraderValidProfileName(const aName: string): Boolean;
function sgcTraderLoadBrokerProfiles(aSettings: TsgcTraderSettings)
  : TsgcTraderBrokerProfiles;
procedure sgcTraderSaveBrokerProfiles(aSettings: TsgcTraderSettings;
  const aProfiles: TsgcTraderBrokerProfiles);
// TsgcTraderRiskLimits.CreateDefault with a 5 % price deviation limit,
// overridden by the risk.* keys present
function sgcTraderLoadRiskLimits(aSettings: TsgcTraderSettings)
  : TsgcTraderRiskLimits;
procedure sgcTraderSaveRiskLimits(aSettings: TsgcTraderSettings;
  const aLimits: TsgcTraderRiskLimits);

implementation

uses
  System.Math, System.UITypes, System.StrUtils, sgcNavigation_Dialog,
  sgcNavigation_Dialog_VCL, sgcEditors_VCL_Lookup, sgcTrader_Hub;

const
  CS_DIALOG_WIDTH = 780;
  CS_DIALOG_HEIGHT = 580;
  CS_BROKER_WIDTH = 480;
  CS_BROKER_HEIGHT = 500;
  CS_MAX_PROFILES = 100;
  CS_RISK_DEVIATION_DEFAULT = 5;

  CS_CMD_OK = 1;
  CS_CMD_CANCEL = 2;
  CS_CMD_ADD = 3;
  CS_CMD_EDIT = 4;
  CS_CMD_REMOVE = 5;
  CS_CMD_ASSIGN = 6;
  CS_CMD_CLEAR = 7;
  CS_CMD_DEFAULT = 8;
  CS_CMD_RESET_ALL = 9;

  CS_PAGE_CAPTIONS: array [TsgcTraderSettingsPage] of string = ('General',
    'Brokers', 'Trading', 'Risk', 'Hotkeys');
  CS_CONFIRM_KEYS: array [0 .. 4] of string = ('market', 'limit', 'stop',
    'cancelAll', 'flatten');
  CS_CONFIRM_CAPTIONS: array [0 .. 4] of string = ('&Market orders',
    '&Limit orders', '&Stop orders', '&Cancel all orders',
    '&Flatten a position');
  CS_SIZE_DEFAULTS: array [0 .. 3] of Integer = (10, 25, 50, 100);

  CS_WITHDRAWAL_WARNING = 'Use API keys WITHOUT withdrawal permission: ' +
    'sgcTrader only reads and trades. Restrict a key to your IP address ' +
    'when the exchange offers it. Keys are stored in the Windows ' +
    'Credential Manager, never in the settings file.';

type
  TsgcTraderBrokerDialog = class(TForm)
  private
    FNew: Boolean;
    FTaken: TArray<string>;
    FLayout: TsgcVCLLayoutControl;
    FBroker: TsgcVCLLookupEdit;
    FProfile: TsgcVCLButtonEdit;
    FTestnet: TsgcVCLToggleSwitchGauge;
    FKey: TsgcVCLButtonEdit;
    FSecret: TsgcVCLButtonEdit;
    FPassphrase: TsgcVCLButtonEdit;
    FError: TsgcLayoutItem;
    FButtons: TsgcVCLToolbar;
    FResult: TsgcTraderBrokerProfile;
    FSecretValue: TsgcTraderApiSecret;
    FHasSecret: Boolean;
    function DoNewEdit(const aCaption, aHint: string; aPassword: Boolean)
      : TsgcVCLButtonEdit;
    procedure DoBuild(const aKeyStatus: string);
    procedure DoSave;
    procedure DoShowError(const aText: string);
    procedure OnButtonsItemClick(Sender: TObject; aItem: TsgcToolbarItem);
  protected
    procedure KeyDown(var aKey: Word; aShift: TShiftState); override;
  public
    class function Execute(aOwner: TComponent; aNew: Boolean;
      const aTaken: TArray<string>; const aKeyStatus: string;
      var aProfile: TsgcTraderBrokerProfile; out aSecret: TsgcTraderApiSecret;
      out aHasSecret: Boolean): Boolean;
  end;

function DoProfileId(const aBroker, aProfile: string): string;
begin
  Result := LowerCase(aBroker + ':' + aProfile);
end;

function DoNoModifiers(aShift: TShiftState): Boolean;
begin
  Result := aShift * [ssShift, ssCtrl, ssAlt] = [];
end;

// a layout label is one line: long texts become several labels
function DoWrapText(const aText: string; aMaxChars: Integer): TArray<string>;
var
  vLine, vWord: string;
begin
  Result := nil;
  vLine := '';
  for vWord in aText.Split([' ']) do
    if (vLine <> '') and (Length(vLine) + 1 + Length(vWord) > aMaxChars) then
    begin
      Result := Result + [vLine];
      vLine := vWord;
    end
    else if vLine = '' then
      vLine := vWord
    else
      vLine := vLine + ' ' + vWord;
  if vLine <> '' then
    Result := Result + [vLine];
end;

function sgcTraderValidProfileName(const aName: string): Boolean;
var
  i: Integer;
begin
  Result := (Length(aName) >= 1) and (Length(aName) <= 32);
  if Result then
    for i := 1 to Length(aName) do
      if not CharInSet(aName[i], ['a' .. 'z', 'A' .. 'Z', '0' .. '9', '-', '_'])
      then
        Exit(False);
end;

function sgcTraderLoadBrokerProfiles(aSettings: TsgcTraderSettings)
  : TsgcTraderBrokerProfiles;
var
  i, vCount: Integer;
  vPath: string;
  vProfile: TsgcTraderBrokerProfile;
begin
  Result := nil;
  vCount := Min(aSettings.GetInt(CS_TRADER_SET_BROKERS + '.count', 0),
    CS_MAX_PROFILES);
  for i := 0 to vCount - 1 do
  begin
    vPath := Format('%s.p%d.', [CS_TRADER_SET_BROKERS, i]);
    vProfile.Broker := aSettings.GetStr(vPath + 'broker', '');
    vProfile.Profile := aSettings.GetStr(vPath + 'profile', '');
    vProfile.Testnet := aSettings.GetBool(vPath + 'testnet', True);
    if sgcTraderValidProfileName(vProfile.Broker) and
      sgcTraderValidProfileName(vProfile.Profile) then
      Result := Result + [vProfile];
  end;
end;

procedure sgcTraderSaveBrokerProfiles(aSettings: TsgcTraderSettings;
  const aProfiles: TsgcTraderBrokerProfiles);
var
  i: Integer;
  vPath: string;
begin
  aSettings.Remove(CS_TRADER_SET_BROKERS);
  aSettings.SetInt(CS_TRADER_SET_BROKERS + '.count', Length(aProfiles));
  for i := 0 to High(aProfiles) do
  begin
    vPath := Format('%s.p%d.', [CS_TRADER_SET_BROKERS, i]);
    aSettings.SetStr(vPath + 'broker', aProfiles[i].Broker);
    aSettings.SetStr(vPath + 'profile', aProfiles[i].Profile);
    aSettings.SetBool(vPath + 'testnet', aProfiles[i].Testnet);
  end;
end;

function sgcTraderLoadRiskLimits(aSettings: TsgcTraderSettings)
  : TsgcTraderRiskLimits;
begin
  Result := TsgcTraderRiskLimits.CreateDefault;
  Result.MaxPriceDeviationPct := CS_RISK_DEVIATION_DEFAULT;
  Result.MaxOrderNotional := aSettings.GetFloat(CS_TRADER_SET_RISK +
    'maxOrderNotional', Result.MaxOrderNotional);
  Result.MaxPositionNotional := aSettings.GetFloat
    (CS_TRADER_SET_RISK + 'maxPositionNotional', Result.MaxPositionNotional);
  Result.MaxPriceDeviationPct :=
    aSettings.GetFloat(CS_TRADER_SET_RISK + 'maxPriceDeviationPct',
    Result.MaxPriceDeviationPct);
  Result.ConfirmAboveNotional :=
    aSettings.GetFloat(CS_TRADER_SET_RISK + 'confirmAboveNotional',
    Result.ConfirmAboveNotional);
  Result.DoubleSubmitWindowMs :=
    aSettings.GetInt(CS_TRADER_SET_RISK + 'doubleSubmitWindowMs',
    Result.DoubleSubmitWindowMs);
  Result.TradingLocked := aSettings.GetBool(CS_TRADER_SET_RISK +
    'tradingLocked', Result.TradingLocked);
end;

procedure sgcTraderSaveRiskLimits(aSettings: TsgcTraderSettings;
  const aLimits: TsgcTraderRiskLimits);
begin
  aSettings.SetFloat(CS_TRADER_SET_RISK + 'maxOrderNotional',
    aLimits.MaxOrderNotional);
  aSettings.SetFloat(CS_TRADER_SET_RISK + 'maxPositionNotional',
    aLimits.MaxPositionNotional);
  aSettings.SetFloat(CS_TRADER_SET_RISK + 'maxPriceDeviationPct',
    aLimits.MaxPriceDeviationPct);
  aSettings.SetFloat(CS_TRADER_SET_RISK + 'confirmAboveNotional',
    aLimits.ConfirmAboveNotional);
  aSettings.SetInt(CS_TRADER_SET_RISK + 'doubleSubmitWindowMs',
    aLimits.DoubleSubmitWindowMs);
  aSettings.SetBool(CS_TRADER_SET_RISK + 'tradingLocked',
    aLimits.TradingLocked);
end;

procedure DoApplyDialogTheme(aForm: TForm);
var
  vTheme: TsgcUITheme;
begin
  vTheme := sgcUIResolveTheme(sgcUIApplicationTheme);
  sgcUIApplyThemeToForm(aForm, vTheme);
  aForm.Color := sgcUIColorToVCL(sgcUIThemeDef(vTheme).Background);
end;

function DoNewButtons(aForm: TForm; const aOk: string;
  aOnClick: TsgcToolbarItemEvent): TsgcVCLToolbar;
var
  oItem: TsgcToolbarItem;
begin
  Result := TsgcVCLToolbar.Create(aForm);
  Result.Parent := aForm;
  Result.Align := alBottom;
  Result.ShowCaptions := True;
  Result.ShowHint := True;
  Result.AccessibleName := 'Dialog commands';
  Result.OnItemClick := aOnClick;
  Result.Items.Add.Kind := tikSpacer;
  oItem := Result.Items.Add;
  oItem.Caption := aOk;
  oItem.Hint := 'Apply the changes (Enter)';
  oItem.Tag := CS_CMD_OK;
  oItem := Result.Items.Add;
  oItem.Caption := 'Cancel';
  oItem.Hint := 'Close without changes (Esc)';
  oItem.Tag := CS_CMD_CANCEL;
end;

function DoNewLayout(aForm: TForm): TsgcVCLLayoutControl;
begin
  Result := TsgcVCLLayoutControl.Create(aForm);
  Result.Parent := aForm;
  Result.Align := alClient;
  Result.AutoAddControls := False;
  Result.Padding := 16;
  Result.ItemSpacing := 8;
  Result.AccessibleName := aForm.Caption;
end;

{ TsgcTraderBrokerDialog }

class function TsgcTraderBrokerDialog.Execute(aOwner: TComponent; aNew: Boolean;
  const aTaken: TArray<string>; const aKeyStatus: string;
  var aProfile: TsgcTraderBrokerProfile; out aSecret: TsgcTraderApiSecret;
  out aHasSecret: Boolean): Boolean;
var
  oDialog: TsgcTraderBrokerDialog;
begin
  aHasSecret := False;
  oDialog := TsgcTraderBrokerDialog.CreateNew(aOwner);
  try
    oDialog.FNew := aNew;
    oDialog.FTaken := aTaken;
    oDialog.FResult := aProfile;
    oDialog.DoBuild(aKeyStatus);
    Result := oDialog.ShowModal = mrOk;
    if Result then
    begin
      aProfile := oDialog.FResult;
      aSecret := oDialog.FSecretValue;
      aHasSecret := oDialog.FHasSecret;
    end;
  finally
    oDialog.Free;
  end;
end;

function TsgcTraderBrokerDialog.DoNewEdit(const aCaption, aHint: string;
  aPassword: Boolean): TsgcVCLButtonEdit;
begin
  Result := TsgcVCLButtonEdit.Create(Self);
  Result.Parent := FLayout;
  Result.TextHint := aHint;
  Result.AccessibleName := StringReplace(aCaption, '&', '', [rfReplaceAll]);
  if aPassword then
    Result.InnerEdit.PasswordChar := '*';
  FLayout.AddControl(Result, aCaption);
end;

procedure TsgcTraderBrokerDialog.DoBuild(const aKeyStatus: string);
var
  oItem: TsgcLayoutItem;
  vKeep, vLine, vId: string;
begin
  if FNew then
    Caption := 'Add broker profile'
  else
    Caption := 'Edit broker profile';
  BorderStyle := bsDialog;
  Position := poOwnerFormCenter;
  KeyPreview := True;
  ClientWidth := MulDiv(CS_BROKER_WIDTH, Screen.PixelsPerInch, 96);
  ClientHeight := MulDiv(CS_BROKER_HEIGHT, Screen.PixelsPerInch, 96);
  FButtons := DoNewButtons(Self, 'OK', OnButtonsItemClick);
  FLayout := DoNewLayout(Self);
  for vLine in DoWrapText(CS_WITHDRAWAL_WARNING, 64) do
    FLayout.Items.AddLabel(vLine);
  // a drop-down list of the broker ids the hub creates; an id of an older
  // or hand edited settings file that is not in the list stays as it is
  FBroker := TsgcVCLLookupEdit.Create(Self);
  FBroker.Parent := FLayout;
  FBroker.PickOnly := True;
  FBroker.TextHint := 'Broker id, for example binance';
  FBroker.AccessibleName := 'Broker';
  for vId in sgcTraderHubBrokerIds do
    FBroker.Items.Add(vId);
  if (FResult.Broker <> '') and (FBroker.Items.IndexOf(FResult.Broker) < 0) then
    FBroker.Items.Add(FResult.Broker);
  FLayout.AddControl(FBroker, '&Broker');
  FProfile := DoNewEdit('&Profile',
    'A name for this account, for example main', False);
  FTestnet := TsgcVCLToggleSwitchGauge.Create(Self);
  FTestnet.Parent := FLayout;
  FTestnet.ShowValue := False;
  FTestnet.SetBounds(0, 0, 56, 28);
  FTestnet.AccessibleName := 'Testnet or demo account';
  oItem := FLayout.AddControl(FTestnet, '&Testnet or demo');
  oItem.HAlign := elhLeft;
  vKeep := '';
  if not FNew then
    vKeep := 'Unchanged, ' + aKeyStatus;
  FKey := DoNewEdit('API &key', IfThen(FNew, 'The API key', vKeep), True);
  FSecret := DoNewEdit('API &secret', IfThen(FNew, 'The API secret',
    vKeep), True);
  FPassphrase := DoNewEdit('P&assphrase',
    'Only for brokers that ask for one', True);
  FError := FLayout.Items.AddLabel('');
  FError.Visible := False;
  FBroker.KeyValue := FResult.Broker;
  FProfile.Text := FResult.Profile;
  FTestnet.Checked := FResult.Testnet;
  // the broker and the name are the key of the entry: remove and add to
  // change them
  FBroker.Enabled := FNew;
  FProfile.Enabled := FNew;
  DoApplyDialogTheme(Self);
end;

procedure TsgcTraderBrokerDialog.DoShowError(const aText: string);
begin
  FError.Caption := aText;
  FError.Visible := aText <> '';
end;

procedure TsgcTraderBrokerDialog.DoSave;
var
  vBroker, vProfile, vKey, vSecret, vPassphrase: string;
begin
  vBroker := LowerCase(Trim(FBroker.Text));
  vProfile := Trim(FProfile.Text);
  if not sgcTraderValidProfileName(vBroker) then
  begin
    DoShowError('The broker id has 1 to 32 letters, digits, hyphens or ' +
      'underscores, for example binance.');
    Exit;
  end;
  if not sgcTraderValidProfileName(vProfile) then
  begin
    DoShowError('The profile name has 1 to 32 letters, digits, hyphens or ' +
      'underscores, for example main.');
    Exit;
  end;
  if FNew and (IndexText(DoProfileId(vBroker, vProfile), FTaken) >= 0) then
  begin
    DoShowError(Format('A profile %s of %s exists already.',
      [vProfile, vBroker]));
    Exit;
  end;
  vKey := Trim(FKey.Text);
  vSecret := Trim(FSecret.Text);
  vPassphrase := FPassphrase.Text;
  FHasSecret := (vKey <> '') or (vSecret <> '') or (vPassphrase <> '');
  if FHasSecret and ((vKey = '') or (vSecret = '')) then
  begin
    DoShowError('Type both the API key and the API secret, or leave every ' +
      'key field empty.');
    Exit;
  end;
  FResult.Broker := vBroker;
  FResult.Profile := vProfile;
  FResult.Testnet := FTestnet.Checked;
  FSecretValue.ApiKey := vKey;
  FSecretValue.ApiSecret := vSecret;
  FSecretValue.Passphrase := vPassphrase;
  ModalResult := mrOk;
end;

procedure TsgcTraderBrokerDialog.OnButtonsItemClick(Sender: TObject;
  aItem: TsgcToolbarItem);
begin
  case aItem.Tag of
    CS_CMD_OK:
      DoSave;
    CS_CMD_CANCEL:
      ModalResult := mrCancel;
  end;
end;

procedure TsgcTraderBrokerDialog.KeyDown(var aKey: Word; aShift: TShiftState);
begin
  // the open broker list takes Enter and Escape itself
  if FBroker.DroppedDown and ((aKey = VK_RETURN) or (aKey = VK_ESCAPE)) then
  begin
    inherited KeyDown(aKey, aShift);
    Exit;
  end;
  if (aKey = VK_ESCAPE) and DoNoModifiers(aShift) then
  begin
    aKey := 0;
    ModalResult := mrCancel;
    Exit;
  end;
  if (aKey = VK_RETURN) and DoNoModifiers(aShift) then
  begin
    aKey := 0;
    DoSave;
    Exit;
  end;
  inherited KeyDown(aKey, aShift);
end;

{ TsgcTraderSettingsDialog }

constructor TsgcTraderSettingsDialog.CreateDialog(aOwner: TComponent;
  aSettings: TsgcTraderSettings; aCommands: TsgcTraderCommands;
  aCredentials: TsgcTraderCredentials);
begin
  inherited CreateNew(aOwner);
  FSettings := aSettings;
  FCommands := aCommands;
  FCredentials := aCredentials;
  FProfiles := TList<TsgcTraderBrokerProfile>.Create;
  FPending := TList<TsgcTraderPendingSecret>.Create;
  DoBuild;
  DoLoad;
end;

destructor TsgcTraderSettingsDialog.Destroy;
begin
  // the keys typed and not applied are dropped here
  FreeAndNil(FPending);
  FreeAndNil(FProfiles);
  inherited Destroy;
end;

class function TsgcTraderSettingsDialog.Execute(aSettings: TsgcTraderSettings;
  aCommands: TsgcTraderCommands; aCredentials: TsgcTraderCredentials): Boolean;
var
  oDialog: TsgcTraderSettingsDialog;
begin
  oDialog := TsgcTraderSettingsDialog.CreateDialog(Application, aSettings,
    aCommands, aCredentials);
  try
    Result := oDialog.ShowModal = mrOk;
  finally
    oDialog.Free;
  end;
end;

class function TsgcTraderSettingsDialog.PageCaption
  (aPage: TsgcTraderSettingsPage): string;
begin
  Result := CS_PAGE_CAPTIONS[aPage];
end;

function TsgcTraderSettingsDialog.DoNewEdit(const aHint: string)
  : TsgcVCLButtonEdit;
begin
  Result := TsgcVCLButtonEdit.Create(Self);
  Result.Parent := FLayout;
  Result.TextHint := aHint;
end;

function TsgcTraderSettingsDialog.DoNewSwitch: TsgcVCLToggleSwitchGauge;
begin
  Result := TsgcVCLToggleSwitchGauge.Create(Self);
  Result.Parent := FLayout;
  Result.ShowValue := False;
  Result.SetBounds(0, 0, 56, 28);
end;

function TsgcTraderSettingsDialog.DoNewSpin(aInteger: Boolean;
  aMin, aMax, aIncrement: Double; const aUnits: string): TsgcVCLSpinEdit;
begin
  Result := TsgcVCLSpinEdit.Create(Self);
  Result.Parent := FLayout;
  if aInteger then
    Result.ValueType := esvInteger
  else
  begin
    Result.ValueType := esvFloat;
    Result.Decimals := 2;
  end;
  Result.MinValue := aMin;
  Result.MaxValue := aMax;
  Result.Increment := aIncrement;
  Result.Units := aUnits;
  Result.Width := 180;
end;

function TsgcTraderSettingsDialog.DoNewRadio(const aCaptions: array of string)
  : TsgcVCLRadioGroup;
var
  i: Integer;
begin
  Result := TsgcVCLRadioGroup.Create(Self);
  Result.Parent := FLayout;
  Result.Columns := Length(aCaptions);
  for i := Low(aCaptions) to High(aCaptions) do
    Result.Items.Add.Caption := aCaptions[i];
  Result.ItemIndex := 0;
end;

function TsgcTraderSettingsDialog.DoNewToolbar(const aName: string)
  : TsgcVCLToolbar;
begin
  Result := TsgcVCLToolbar.Create(Self);
  Result.Parent := FLayout;
  Result.Align := alNone;
  Result.ShowCaptions := True;
  Result.ShowHint := True;
  Result.AccessibleName := aName;
end;

function TsgcTraderSettingsDialog.DoNewGrid(const aName: string): TsgcVCLGrid;
begin
  Result := TsgcVCLGrid.Create(Self);
  Result.Parent := FLayout;
  Result.AccessibleName := aName;
  Result.ReadOnly := True;
  Result.AlternateRows := False;
  Result.GridLinesV := False;
  Result.ShowTruncatedHints := True;
end;

procedure TsgcTraderSettingsDialog.DoAddButton(aToolbar: TsgcVCLToolbar;
  const aCaption, aHint: string; aTag: Integer);
var
  oItem: TsgcToolbarItem;
begin
  oItem := aToolbar.Items.Add;
  oItem.Caption := aCaption;
  oItem.Hint := aHint;
  oItem.Tag := aTag;
end;

function TsgcTraderSettingsDialog.DoAddRow(aControl: TControl;
  const aCaption: string; aGroup: TsgcLayoutItem; aHeight: Integer = 0)
  : TsgcLayoutItem;
begin
  Result := FLayout.AddControl(aControl, aCaption, aGroup);
  if aCaption = '' then
    Result.CaptionPosition := elcNone;
  if aHeight > 0 then
    Result.Height := aHeight;
  if (aControl is TsgcVCLToggleSwitchGauge) or (aControl is TsgcVCLSpinEdit)
  then
    Result.HAlign := elhLeft;
end;

procedure TsgcTraderSettingsDialog.DoBuild;
var
  vPage: TsgcTraderSettingsPage;
  oPages: array [TsgcTraderSettingsPage] of TsgcLayoutItem;
begin
  Caption := 'Settings';
  BorderStyle := bsDialog;
  Position := poOwnerFormCenter;
  KeyPreview := True;
  ClientWidth := MulDiv(CS_DIALOG_WIDTH, Screen.PixelsPerInch, 96);
  ClientHeight := MulDiv(CS_DIALOG_HEIGHT, Screen.PixelsPerInch, 96);
  FButtons := DoNewButtons(Self, 'OK', OnButtonsItemClick);
  FLayout := DoNewLayout(Self);
  FTabs := FLayout.Items.AddTabs;
  FTabs.Name := 'tabsSettings';
  for vPage := Low(TsgcTraderSettingsPage) to High(TsgcTraderSettingsPage) do
    oPages[vPage] := FTabs.Items.AddGroup(CS_PAGE_CAPTIONS[vPage]);
  DoBuildGeneral(oPages[tspGeneral]);
  DoBuildBrokers(oPages[tspBrokers]);
  DoBuildTrading(oPages[tspTrading]);
  DoBuildRisk(oPages[tspRisk]);
  DoBuildHotkeys(oPages[tspHotkeys]);
  FError := FLayout.Items.AddLabel('');
  FError.Visible := False;
  DoApplyDialogTheme(Self);
end;

procedure TsgcTraderSettingsDialog.DoBuildGeneral(aPage: TsgcLayoutItem);
begin
  FTheme := DoNewRadio(['Dark', 'Light']);
  FTheme.AccessibleName := 'Theme';
  DoAddRow(FTheme, '&Theme', aPage, 36);
  FAccent := DoNewEdit('#RRGGBB, empty for the Windows accent colour');
  FAccent.AccessibleName := 'Accent colour';
  DoAddRow(FAccent, '&Accent colour', aPage);
  FFrameRate := DoNewRadio(['30 per second', '60 per second']);
  FFrameRate.AccessibleName := 'Frame rate';
  DoAddRow(FFrameRate, '&Frame rate', aPage, 36);
  FDensity := DoNewRadio(['Compact', 'Comfortable']);
  FDensity.AccessibleName := 'Density';
  DoAddRow(FDensity, '&Density', aPage, 36);
  FColors := DoNewRadio(['Green and red', 'Blue and orange (colour-blind)']);
  FColors.AccessibleName := 'Price colours';
  DoAddRow(FColors, '&Price colours', aPage, 36);
  aPage.Items.AddLabel('The frame rate is how often prices and charts are ' +
    'redrawn: 30 saves power, 60 is smoother.');
end;

procedure TsgcTraderSettingsDialog.DoBuildBrokers(aPage: TsgcLayoutItem);
var
  oBar: TsgcVCLToolbar;
  vLine: string;
begin
  for vLine in DoWrapText(CS_WITHDRAWAL_WARNING, 110) do
    aPage.Items.AddLabel(vLine);
  oBar := DoNewToolbar('Broker profile commands');
  oBar.OnItemClick := OnBrokerBarItemClick;
  DoAddButton(oBar, 'Add...', 'Add a broker profile and its API key',
    CS_CMD_ADD);
  DoAddButton(oBar, 'Edit...', 'Edit the selected profile or replace its key',
    CS_CMD_EDIT);
  DoAddButton(oBar, 'Remove', 'Remove the selected profile, its key is ' +
    'deleted on OK', CS_CMD_REMOVE);
  DoAddRow(oBar, '', aPage);
  FBrokerGrid := DoNewGrid('Broker profiles');
  FBrokerGrid.Columns.Add('broker', 'Broker', gdtText).Width := 140;
  FBrokerGrid.Columns.Add('profile', 'Profile', gdtText).Width := 140;
  FBrokerGrid.Columns.Add('network', 'Network', gdtText).Width := 120;
  FBrokerGrid.Columns.Add('key', 'API key', gdtText).Width := 260;
  FBrokerGrid.AutoFitColumns := True;
  FBrokerGrid.OnDblClick := OnBrokerGridDblClick;
  DoAddRow(FBrokerGrid, '', aPage, 280);
end;

procedure TsgcTraderSettingsDialog.DoBuildTrading(aPage: TsgcLayoutItem);
var
  i: Integer;
  vLine: string;
  oRow, oLeft, oRight, oGroup: TsgcLayoutItem;
begin
  oRow := aPage.Items.AddGroup('');
  oRow.Direction := eldHorizontal;
  oLeft := oRow.Items.AddGroup('');
  oRight := oRow.Items.AddGroup('');
  oGroup := oLeft.Items.AddGroup('Confirm before sending');
  for i := Low(FConfirm) to High(FConfirm) do
  begin
    FConfirm[i] := DoNewSwitch;
    FConfirm[i].AccessibleName := StringReplace(CS_CONFIRM_CAPTIONS[i], '&', '',
      [rfReplaceAll]);
    DoAddRow(FConfirm[i], CS_CONFIRM_CAPTIONS[i], oGroup);
  end;
  oGroup := oRight.Items.AddGroup('One-click trading');
  FOneClick := DoNewSwitch;
  FOneClick.AccessibleName := 'One-click trading';
  FOneClick.OnChange := OnOneClickChange;
  DoAddRow(FOneClick, '&One-click trading', oGroup);
  for vLine in DoWrapText('Off by default. When on, a click on a price or ' +
    'a trading hotkey sends the order at once, without a confirmation.', 48) do
    oGroup.Items.AddLabel(vLine);
  FChartOneClick := DoNewSwitch;
  FChartOneClick.AccessibleName := 'Chart one click trading';
  DoAddRow(FChartOneClick, 'C&hart one click trading', oGroup);
  for vLine in DoWrapText('Off by default. When on, an order asked on the ' +
    'chart is sent by the linked order entry at once. The risk ' +
    'confirmations still apply.', 48) do
    oGroup.Items.AddLabel(vLine);
  oGroup := oRight.Items.AddGroup('Order size presets');
  for i := Low(FSizes) to High(FSizes) do
  begin
    FSizes[i] := DoNewSpin(True, 1, 100, 5, '% of balance');
    FSizes[i].AccessibleName := Format('Size preset %d', [i + 1]);
    DoAddRow(FSizes[i], Format('Preset &%d', [i + 1]), oGroup);
  end;
end;

procedure TsgcTraderSettingsDialog.DoBuildRisk(aPage: TsgcLayoutItem);
begin
  aPage.Items.AddLabel('Checked before an order is sent. 0 turns a limit ' +
    'off. Values are in the quote currency of the symbol (USDT for BTCUSDT).');
  FMaxOrder := DoNewSpin(False, 0, 1E12, 100, '');
  FMaxOrder.AccessibleName := 'Max order value';
  DoAddRow(FMaxOrder, 'Max &order value', aPage);
  FMaxPosition := DoNewSpin(False, 0, 1E12, 100, '');
  FMaxPosition.AccessibleName := 'Max position value';
  DoAddRow(FMaxPosition, 'Max &position value', aPage);
  FConfirmAbove := DoNewSpin(False, 0, 1E12, 100, '');
  FConfirmAbove.AccessibleName := 'Confirm orders above';
  DoAddRow(FConfirmAbove, '&Confirm orders above', aPage);
  FMaxDeviation := DoNewSpin(False, 0, 100, 0.5, '%');
  FMaxDeviation.AccessibleName := 'Max distance from market in percent';
  DoAddRow(FMaxDeviation, 'Max &distance from market', aPage);
  FDoubleSubmit := DoNewSpin(True, 0, 60000, 500, 'ms');
  FDoubleSubmit.AccessibleName := 'Block a repeated order within milliseconds';
  DoAddRow(FDoubleSubmit, '&Block a repeated order', aPage);
  FLocked := DoNewSwitch;
  FLocked.AccessibleName := 'Trading locked';
  DoAddRow(FLocked, 'Trading &locked (kill switch)', aPage);
end;

procedure TsgcTraderSettingsDialog.DoBuildHotkeys(aPage: TsgcLayoutItem);
var
  oRow: TsgcLayoutItem;
  oBar: TsgcVCLToolbar;
  vLine: string;
begin
  FKeyGrid := DoNewGrid('Commands and shortcuts');
  FKeyGrid.Columns.Add('command', 'Command', gdtText).Width := 240;
  FKeyGrid.Columns.Add('category', 'Category', gdtText).Width := 110;
  FKeyGrid.Columns.Add('shortcut', 'Shortcut', gdtText).Width := 140;
  FKeyGrid.Columns.Add('state', 'State', gdtText).Width := 120;
  FKeyGrid.AutoFitColumns := True;
  FKeyGrid.OnSelectionChange := OnKeyGridSelection;
  DoAddRow(FKeyGrid, '', aPage, 250);
  oRow := aPage.Items.AddGroup('');
  oRow.Direction := eldHorizontal;
  FCapture := DoNewEdit('Click here and press the new shortcut');
  FCapture.AccessibleName := 'New shortcut';
  DoAddRow(FCapture, '&Shortcut', oRow);
  oBar := DoNewToolbar('Shortcut commands');
  oBar.OnItemClick := OnKeyBarItemClick;
  DoAddButton(oBar, 'Assign', 'Bind the shortcut typed to the selected ' +
    'command, moving it from another command', CS_CMD_ASSIGN);
  DoAddButton(oBar, 'Clear', 'The selected command without shortcut',
    CS_CMD_CLEAR);
  DoAddButton(oBar, 'Default', 'The default shortcut of the selected command',
    CS_CMD_DEFAULT);
  DoAddButton(oBar, 'Reset all', 'Every command back to its default shortcut',
    CS_CMD_RESET_ALL);
  DoAddRow(oBar, '', oRow);
  FKeyState := aPage.Items.AddLabel('');
  for vLine in DoWrapText('A shortcut without Ctrl or Alt does not work ' +
    'while you type in a text field. The trading commands (Buy at ask, Sell ' +
    'at bid, Cancel all orders, Flatten position) have no default shortcut: ' +
    'bind them here, they run while the broker is live.', 110) do
    aPage.Items.AddLabel(vLine);
end;

procedure TsgcTraderSettingsDialog.DoLoad;
var
  i: Integer;
  vProfile: TsgcTraderBrokerProfile;
  vLimits: TsgcTraderRiskLimits;
begin
  if SameText(FSettings.GetStr(CS_TRADER_SET_THEME, 'dark'), 'light') then
    FTheme.ItemIndex := 1
  else
    FTheme.ItemIndex := 0;
  FAccent.Text := FSettings.GetStr(CS_TRADER_SET_ACCENT, '');
  if FSettings.GetInt(CS_TRADER_SET_FRAME_RATE, 30) >= 60 then
    FFrameRate.ItemIndex := 1
  else
    FFrameRate.ItemIndex := 0;
  if SameText(FSettings.GetStr(CS_TRADER_SET_DENSITY, 'compact'), 'comfortable')
  then
    FDensity.ItemIndex := 1
  else
    FDensity.ItemIndex := 0;
  if SameText(FSettings.GetStr(CS_TRADER_SET_COLORS, 'greenRed'), 'blueOrange')
  then
    FColors.ItemIndex := 1
  else
    FColors.ItemIndex := 0;
  for vProfile in sgcTraderLoadBrokerProfiles(FSettings) do
    FProfiles.Add(vProfile);
  DoFillBrokers;
  for i := Low(FConfirm) to High(FConfirm) do
    FConfirm[i].Checked := FSettings.GetBool(CS_TRADER_SET_CONFIRM +
      CS_CONFIRM_KEYS[i], True);
  FOneClickLock := True;
  try
    FOneClick.Checked := FSettings.GetBool(CS_TRADER_SET_ONE_CLICK, False);
    FChartOneClick.Checked := FSettings.GetBool
      (CS_TRADER_SET_CHART_ONE_CLICK, False);
  finally
    FOneClickLock := False;
  end;
  for i := Low(FSizes) to High(FSizes) do
    FSizes[i].Value := EnsureRange(FSettings.GetInt(CS_TRADER_SET_SIZE_PRESET +
      IntToStr(i + 1), CS_SIZE_DEFAULTS[i]), 1, 100);
  vLimits := sgcTraderLoadRiskLimits(FSettings);
  FMaxOrder.Value := vLimits.MaxOrderNotional;
  FMaxPosition.Value := vLimits.MaxPositionNotional;
  FConfirmAbove.Value := vLimits.ConfirmAboveNotional;
  FMaxDeviation.Value := vLimits.MaxPriceDeviationPct;
  FDoubleSubmit.Value := vLimits.DoubleSubmitWindowMs;
  FLocked.Checked := vLimits.TradingLocked;
  SetLength(FKeys, FCommands.Count);
  for i := 0 to FCommands.Count - 1 do
    FKeys[i] := FCommands[i].ShortCut;
  DoFillKeys;
  DoShowError('');
end;

procedure TsgcTraderSettingsDialog.SelectPage(aPage: TsgcTraderSettingsPage);
begin
  FTabs.ActiveTab := Ord(aPage);
end;

procedure TsgcTraderSettingsDialog.DoShowError(const aText: string);
begin
  FError.Caption := aText;
  FError.Visible := aText <> '';
end;

{ brokers }

function TsgcTraderSettingsDialog.ProfileCount: Integer;
begin
  Result := FProfiles.Count;
end;

function TsgcTraderSettingsDialog.KeyStatus(aIndex: Integer): string;
var
  i: Integer;
  vProfile: TsgcTraderBrokerProfile;
  vSecret: TsgcTraderApiSecret;
begin
  vProfile := FProfiles[aIndex];
  // the last change waiting for OK wins
  for i := FPending.Count - 1 downto 0 do
    if SameText(FPending[i].Broker, vProfile.Broker) and
      SameText(FPending[i].Profile, vProfile.Profile) then
    begin
      if FPending[i].Remove then
        Result := 'No key'
      else
        Result := 'Key ' + TsgcTraderCredentials.MaskSecret
          (FPending[i].Secret.ApiKey) + ', saved on OK';
      Exit;
    end;
  try
    if FCredentials.TryLoad(vProfile.Broker, vProfile.Profile, vSecret) then
      Result := 'Key ' + TsgcTraderCredentials.MaskSecret(vSecret.ApiKey)
    else
      Result := 'No key';
  except
    on E: Exception do
      Result := 'Unknown: ' + E.Message;
  end;
end;

procedure TsgcTraderSettingsDialog.DoFillBrokers;
var
  i: Integer;
  vNetwork: string;
begin
  FBrokerGrid.Data.BeginUpdate;
  try
    FBrokerGrid.Data.Clear;
    for i := 0 to FProfiles.Count - 1 do
    begin
      if FProfiles[i].Testnet then
        vNetwork := 'Testnet or demo'
      else
        vNetwork := 'Live';
      FBrokerGrid.Data.AppendRow(IntToStr(i),
        [FProfiles[i].Broker, FProfiles[i].Profile, vNetwork, KeyStatus(i)]);
    end;
  finally
    FBrokerGrid.Data.EndUpdate;
  end;
end;

function TsgcTraderSettingsDialog.DoSelectedProfile: Integer;
begin
  Result := StrToIntDef(FBrokerGrid.SelectedKey, -1);
  if (Result < 0) or (Result >= FProfiles.Count) then
    Result := -1;
end;

function TsgcTraderSettingsDialog.StoreProfile(aIndex: Integer;
  const aProfile: TsgcTraderBrokerProfile; const aSecret: TsgcTraderApiSecret;
  aHasSecret: Boolean): Integer;
var
  vPending: TsgcTraderPendingSecret;
begin
  if not sgcTraderValidProfileName(aProfile.Broker) or
    not sgcTraderValidProfileName(aProfile.Profile) then
    raise EArgumentException.Create('Invalid broker id or profile name');
  if aIndex < 0 then
  begin
    FProfiles.Add(aProfile);
    Result := FProfiles.Count - 1;
  end
  else
  begin
    FProfiles[aIndex] := aProfile;
    Result := aIndex;
  end;
  if aHasSecret then
  begin
    vPending.Broker := aProfile.Broker;
    vPending.Profile := aProfile.Profile;
    vPending.Secret := aSecret;
    vPending.Remove := False;
    FPending.Add(vPending);
  end;
  DoFillBrokers;
end;

procedure TsgcTraderSettingsDialog.RemoveProfile(aIndex: Integer);
var
  vPending: TsgcTraderPendingSecret;
begin
  vPending.Broker := FProfiles[aIndex].Broker;
  vPending.Profile := FProfiles[aIndex].Profile;
  vPending.Secret := Default (TsgcTraderApiSecret);
  vPending.Remove := True;
  FPending.Add(vPending);
  FProfiles.Delete(aIndex);
  DoFillBrokers;
end;

procedure TsgcTraderSettingsDialog.DoEditProfile(aIndex: Integer);
var
  i: Integer;
  vProfile: TsgcTraderBrokerProfile;
  vSecret: TsgcTraderApiSecret;
  vHasSecret: Boolean;
  vTaken: TArray<string>;
  vStatus: string;
begin
  vTaken := nil;
  for i := 0 to FProfiles.Count - 1 do
    if i <> aIndex then
      vTaken := vTaken + [DoProfileId(FProfiles[i].Broker,
        FProfiles[i].Profile)];
  vStatus := '';
  if aIndex >= 0 then
  begin
    vProfile := FProfiles[aIndex];
    vStatus := KeyStatus(aIndex);
  end
  else
  begin
    vProfile.Broker := '';
    vProfile.Profile := 'main';
    vProfile.Testnet := True;
  end;
  if TsgcTraderBrokerDialog.Execute(Self, aIndex < 0, vTaken, vStatus, vProfile,
    vSecret, vHasSecret) then
    StoreProfile(aIndex, vProfile, vSecret, vHasSecret);
end;

procedure TsgcTraderSettingsDialog.OnBrokerBarItemClick(Sender: TObject;
  aItem: TsgcToolbarItem);
var
  vIndex: Integer;
begin
  DoShowError('');
  if aItem.Tag = CS_CMD_ADD then
  begin
    DoEditProfile(-1);
    Exit;
  end;
  vIndex := DoSelectedProfile;
  if vIndex < 0 then
  begin
    DoShowError('Select a broker profile first.');
    Exit;
  end;
  case aItem.Tag of
    CS_CMD_EDIT:
      DoEditProfile(vIndex);
    CS_CMD_REMOVE:
      RemoveProfile(vIndex);
  end;
end;

procedure TsgcTraderSettingsDialog.OnBrokerGridDblClick(Sender: TObject);
begin
  if DoSelectedProfile >= 0 then
    DoEditProfile(DoSelectedProfile);
end;

{ trading }

function TsgcTraderSettingsDialog.DoConfirmOneClick: Boolean;
var
  oDialog: TsgcVCLTaskDialog;
begin
  oDialog := TsgcVCLTaskDialog.Create(nil);
  try
    oDialog.Caption := 'sgcTrader';
    oDialog.Title := 'Turn on one-click trading?';
    oDialog.Text := 'An order is then sent the moment you click a price or ' +
      'press a trading hotkey, without a confirmation. Turn it on only when ' +
      'you trade fast and accept that risk.';
    oDialog.Icon := dicWarning;
    oDialog.CommonButtons := [dcbYes, dcbNo];
    oDialog.DefaultButton := dcbNo;
    Result := oDialog.Execute(Handle) and (oDialog.ModalResult = mrYes);
  finally
    oDialog.Free;
  end;
end;

procedure TsgcTraderSettingsDialog.OnOneClickChange(Sender: TObject);
begin
  if FOneClickLock or not FOneClick.Checked then
    Exit;
  if DoConfirmOneClick then
    Exit;
  FOneClickLock := True;
  try
    FOneClick.Checked := False;
  finally
    FOneClickLock := False;
  end;
end;

{ hotkeys }

function TsgcTraderSettingsDialog.DoKeyStateText(aIndex: Integer): string;
begin
  if FCommands[aIndex].Reserved then
    Result := 'Reserved'
  else if FKeys[aIndex] = FCommands[aIndex].DefaultShortCut then
    Result := 'Default'
  else
    Result := 'Changed';
end;

procedure TsgcTraderSettingsDialog.DoFillKeys;
var
  i: Integer;
begin
  FKeyGrid.Data.BeginUpdate;
  try
    FKeyGrid.Data.Clear;
    for i := 0 to FCommands.Count - 1 do
      FKeyGrid.Data.AppendRow(IntToStr(i), [FCommands[i].Caption,
        FCommands[i].Category, sgcTraderShortCutText(FKeys[i]),
        DoKeyStateText(i)]);
  finally
    FKeyGrid.Data.EndUpdate;
  end;
end;

procedure TsgcTraderSettingsDialog.DoUpdateKeyRow(aIndex: Integer);
begin
  FKeyGrid.Data.UpdateCell(IntToStr(aIndex), 'shortcut',
    sgcTraderShortCutText(FKeys[aIndex]));
  FKeyGrid.Data.UpdateCell(IntToStr(aIndex), 'state', DoKeyStateText(aIndex));
end;

function TsgcTraderSettingsDialog.DoSelectedCommand: Integer;
begin
  Result := StrToIntDef(FKeyGrid.SelectedKey, -1);
  if (Result < 0) or (Result >= FCommands.Count) then
    Result := -1;
end;

function TsgcTraderSettingsDialog.DoKeyOwner(aShortCut: TShortCut;
  aExcept: Integer): Integer;
var
  i: Integer;
begin
  Result := -1;
  if aShortCut <> 0 then
    for i := 0 to High(FKeys) do
      if (i <> aExcept) and (FKeys[i] = aShortCut) then
        Exit(i);
end;

procedure TsgcTraderSettingsDialog.DoShowKeyState(const aText: string);
begin
  FKeyState.Caption := aText;
end;

procedure TsgcTraderSettingsDialog.OnKeyGridSelection(Sender: TObject);
var
  vIndex: Integer;
begin
  vIndex := DoSelectedCommand;
  if vIndex < 0 then
    Exit;
  FCaptured := FKeys[vIndex];
  FCapture.Text := sgcTraderShortCutText(FCaptured);
  DoShowKeyState('');
end;

function TsgcTraderSettingsDialog.DoCapturing: Boolean;
begin
  Result := (FCapture <> nil) and (ActiveControl <> nil) and
    ((ActiveControl = FCapture) or (ActiveControl.Parent = FCapture));
end;

function TsgcTraderSettingsDialog.DoCaptureKey(aKey: Word;
  aShift: TShiftState): Boolean;
begin
  // Tab moves on; plain Esc and Enter stay the dialog keys
  Result := not((aKey = VK_TAB) or (DoNoModifiers(aShift) and
    ((aKey = VK_ESCAPE) or (aKey = VK_RETURN))));
  if not Result then
    Exit;
  // a modifier alone: wait for the key
  if (aKey = VK_SHIFT) or (aKey = VK_CONTROL) or (aKey = VK_MENU) or
    (aKey = VK_LWIN) or (aKey = VK_RWIN) then
    Exit;
  if DoNoModifiers(aShift) and ((aKey = VK_BACK) or (aKey = VK_DELETE)) then
    FCaptured := 0
  else
    FCaptured := ShortCut(aKey, aShift * [ssShift, ssCtrl, ssAlt]);
  FCapture.Text := sgcTraderShortCutText(FCaptured);
  DoAssignCaptured(False);
end;

procedure TsgcTraderSettingsDialog.DoAssignCaptured(aForce: Boolean);
var
  vIndex, vOther: Integer;
  vText, vState: string;
begin
  vIndex := DoSelectedCommand;
  if vIndex < 0 then
  begin
    DoShowKeyState('Select a command first.');
    Exit;
  end;
  vText := sgcTraderShortCutText(FCaptured);
  vOther := DoKeyOwner(FCaptured, vIndex);
  if (vOther >= 0) and not aForce then
  begin
    DoShowKeyState(Format('%s is the shortcut of "%s". Press Assign to move ' +
      'it to "%s".', [vText, FCommands[vOther].Caption,
      FCommands[vIndex].Caption]));
    Exit;
  end;
  if vOther >= 0 then
  begin
    FKeys[vOther] := 0;
    DoUpdateKeyRow(vOther);
  end;
  FKeys[vIndex] := FCaptured;
  DoUpdateKeyRow(vIndex);
  if FCaptured = 0 then
    vState := Format('"%s" has no shortcut.', [FCommands[vIndex].Caption])
  else if vOther >= 0 then
    vState := Format('%s moved from "%s" to "%s".',
      [vText, FCommands[vOther].Caption, FCommands[vIndex].Caption])
  else
    vState := Format('%s runs "%s".', [vText, FCommands[vIndex].Caption]);
  if (FCaptured <> 0) and not sgcTraderShortCutWhileTyping(FCaptured) then
    vState := vState + ' Without Ctrl or Alt it does not work while you type.';
  DoShowKeyState(vState);
end;

procedure TsgcTraderSettingsDialog.OnKeyBarItemClick(Sender: TObject;
  aItem: TsgcToolbarItem);
var
  i, vIndex: Integer;
begin
  if aItem.Tag = CS_CMD_RESET_ALL then
  begin
    for i := 0 to FCommands.Count - 1 do
      FKeys[i] := FCommands[i].DefaultShortCut;
    DoFillKeys;
    DoShowKeyState('Every shortcut is back to its default.');
    Exit;
  end;
  vIndex := DoSelectedCommand;
  if vIndex < 0 then
  begin
    DoShowKeyState('Select a command first.');
    Exit;
  end;
  case aItem.Tag of
    CS_CMD_CLEAR:
      FCaptured := 0;
    CS_CMD_DEFAULT:
      FCaptured := FCommands[vIndex].DefaultShortCut;
  end;
  FCapture.Text := sgcTraderShortCutText(FCaptured);
  DoAssignCaptured(True);
end;

{ OK }

function TsgcTraderSettingsDialog.Apply: Boolean;
var
  i, vValue: Integer;
  vAccent: string;
  vPending: TsgcTraderPendingSecret;
  vLimits: TsgcTraderRiskLimits;
begin
  Result := False;
  DoShowError('');
  vAccent := Trim(FAccent.Text);
  if (vAccent <> '') and not((Length(vAccent) = 7) and (vAccent[1] = '#') and
    TryStrToInt('$' + Copy(vAccent, 2, 6), vValue)) then
  begin
    SelectPage(tspGeneral);
    DoShowError('The accent colour is #RRGGBB, for example #0078D4, or empty ' +
      'for the Windows accent colour.');
    Exit;
  end;
  // the keys first: when the Credential Manager fails nothing else changes
  try
    while FPending.Count > 0 do
    begin
      vPending := FPending[0];
      if vPending.Remove then
        FCredentials.Delete(vPending.Broker, vPending.Profile)
      else
        FCredentials.Save(vPending.Broker, vPending.Profile, vPending.Secret);
      FPending.Delete(0);
    end;
  except
    on E: Exception do
    begin
      SelectPage(tspBrokers);
      DoShowError('The API key could not be stored: ' + E.Message);
      Exit;
    end;
  end;
  if FTheme.ItemIndex = 1 then
    FSettings.SetStr(CS_TRADER_SET_THEME, 'light')
  else
    FSettings.SetStr(CS_TRADER_SET_THEME, 'dark');
  FSettings.SetStr(CS_TRADER_SET_ACCENT, UpperCase(vAccent));
  if FFrameRate.ItemIndex = 1 then
    FSettings.SetInt(CS_TRADER_SET_FRAME_RATE, 60)
  else
    FSettings.SetInt(CS_TRADER_SET_FRAME_RATE, 30);
  if FDensity.ItemIndex = 1 then
    FSettings.SetStr(CS_TRADER_SET_DENSITY, 'comfortable')
  else
    FSettings.SetStr(CS_TRADER_SET_DENSITY, 'compact');
  if FColors.ItemIndex = 1 then
    FSettings.SetStr(CS_TRADER_SET_COLORS, 'blueOrange')
  else
    FSettings.SetStr(CS_TRADER_SET_COLORS, 'greenRed');
  sgcTraderSaveBrokerProfiles(FSettings, FProfiles.ToArray);
  for i := Low(FConfirm) to High(FConfirm) do
    FSettings.SetBool(CS_TRADER_SET_CONFIRM + CS_CONFIRM_KEYS[i],
      FConfirm[i].Checked);
  FSettings.SetBool(CS_TRADER_SET_ONE_CLICK, FOneClick.Checked);
  FSettings.SetBool(CS_TRADER_SET_CHART_ONE_CLICK, FChartOneClick.Checked);
  for i := Low(FSizes) to High(FSizes) do
    FSettings.SetInt(CS_TRADER_SET_SIZE_PRESET + IntToStr(i + 1),
      Round(FSizes[i].Value));
  vLimits := TsgcTraderRiskLimits.CreateDefault;
  vLimits.MaxOrderNotional := FMaxOrder.Value;
  vLimits.MaxPositionNotional := FMaxPosition.Value;
  vLimits.ConfirmAboveNotional := FConfirmAbove.Value;
  vLimits.MaxPriceDeviationPct := FMaxDeviation.Value;
  vLimits.DoubleSubmitWindowMs := Round(FDoubleSubmit.Value);
  vLimits.TradingLocked := FLocked.Checked;
  sgcTraderSaveRiskLimits(FSettings, vLimits);
  for i := 0 to FCommands.Count - 1 do
    FCommands[i].ShortCut := FKeys[i];
  FCommands.SaveKeymap(FSettings);
  Result := True;
end;

procedure TsgcTraderSettingsDialog.DoOK;
begin
  if Apply then
    ModalResult := mrOk;
end;

procedure TsgcTraderSettingsDialog.OnButtonsItemClick(Sender: TObject;
  aItem: TsgcToolbarItem);
begin
  case aItem.Tag of
    CS_CMD_OK:
      DoOK;
    CS_CMD_CANCEL:
      ModalResult := mrCancel;
  end;
end;

procedure TsgcTraderSettingsDialog.KeyDown(var aKey: Word; aShift: TShiftState);
begin
  if DoCapturing and DoCaptureKey(aKey, aShift) then
  begin
    aKey := 0;
    Exit;
  end;
  if (aKey = VK_ESCAPE) and DoNoModifiers(aShift) then
  begin
    aKey := 0;
    ModalResult := mrCancel;
    Exit;
  end;
  if (aKey = VK_RETURN) and DoNoModifiers(aShift) then
  begin
    aKey := 0;
    DoOK;
    Exit;
  end;
  inherited KeyDown(aKey, aShift);
end;

procedure TsgcTraderSettingsDialog.KeyPress(var aKey: Char);
begin
  // the shortcut field shows the shortcut, never the character typed
  if DoCapturing then
  begin
    aKey := #0;
    Exit;
  end;
  inherited KeyPress(aKey);
end;

end.
