{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_UI_Chart_Indicators;

{$I sgcVer.inc}
{ The indicators of the Chart panel (phase 4.1b): the sgcCharts indicator
  series with the price series as Source (overlays on the price pane, the
  others in a pane of their own inserted above the volume pane), a legend
  label per indicator with its parameters and a remove X, and the picker
  (an owned tool window with sgcUI controls). }

interface

uses
  System.SysUtils, System.Classes, System.Types, System.Math,
  System.Generics.Collections,
  Vcl.Graphics, Vcl.Controls, Vcl.Forms, Vcl.StdCtrls, Vcl.ExtCtrls,
  // sgc
  sgcUICore_Canvas, sgcUICore_Theme, sgcUICore_Theme_VCL, sgcCharts_Types,
  sgcCharts_Axis, sgcCharts_Chart, sgcCharts_Series_Financial,
  sgcToolbar_Model, sgcToolbar_VCL, sgcEditors_VCL_Value,
  sgcTrader_UI_Chart_Setup;

type
  { one active indicator: its series, for the oscillators its pane and
    vertical axis, and its legend }
  TsgcTraderChartIndicatorView = class
  private
    FIndicator: TsgcTraderChartIndicator;
    FSeries: TsgcChartSeries_Indicator;
    FPane: TsgcChartPane;
    FAxis: TsgcChartAxis;
    FLegend: TPanel;
    FCaption: TLabel;
    FRemove: TLabel;
    FLeft: Integer;
    FTop: Integer;
  public
    property Indicator: TsgcTraderChartIndicator read FIndicator;
    property Series: TsgcChartSeries_Indicator read FSeries;
  end;

  { the active indicators of a chart }
  TsgcTraderChartIndicatorList = class
  private
    FOwner: TComponent;
    FChart: TsgcChart;
    FSource: TsgcChartSeries;
    FHost: TWinControl;
    FAxisX: string;
    FAxisPrice: string;
    FVolumePane: string;
    FPriceMask: string;
    FItems: TObjectList<TsgcTraderChartIndicatorView>;
    FTrash: TObjectList<TPanel>;
    FNextId: Integer;
    FTheme: TsgcUITheme;
    FOnChange: TNotifyEvent;
    procedure OnRemoveClick(Sender: TObject);
    procedure DoNewSeries(aView: TsgcTraderChartIndicatorView);
    procedure DoNewLegend(aView: TsgcTraderChartIndicatorView);
    procedure DoThemeLegend(aView: TsgcTraderChartIndicatorView);
    procedure DoLayoutPanes;
    procedure DoRecolor;
    function GetCount: Integer;
    function GetItem(aIndex: Integer): TsgcTraderChartIndicatorView;
  public
    constructor Create(aOwner: TComponent; aChart: TsgcChart;
      aSource: TsgcChartSeries; aHost: TWinControl;
      const aAxisX, aAxisPrice, aVolumePane: string);
    destructor Destroy; override;
    { False with the reason when invalid or past the limits }
    function Add(const aIndicator: TsgcTraderChartIndicator;
      out aReason: string): Boolean;
    procedure Delete(aIndex: Integer);
    procedure Clear;
    { every indicator computed in full on the next render: the bars of the
      source were replaced (another symbol or interval) }
    procedure Recalculate;
    function Indicators: TsgcTraderChartIndicators;
    { the label format of the price axis, for the MACD and ATR axes }
    procedure SetPriceMask(const aMask: string);
    { moves the legends to their panes; cheap, once per frame }
    procedure UpdateLegends(aShow: Boolean);
    procedure ApplyTheme(aTheme: TsgcUITheme);
    property Count: Integer read GetCount;
    property Items[aIndex: Integer]: TsgcTraderChartIndicatorView
      read GetItem; default;
    { an indicator was added or removed by the user }
    property OnChange: TNotifyEvent read FOnChange write FOnChange;
  end;

  TsgcTraderChartIndicatorAddEvent = function(Sender: TObject;
    const aIndicator: TsgcTraderChartIndicator; out aReason: string)
    : Boolean of object;

  { the picker: one toggle per indicator, its parameters with the defaults,
    Add and Defaults }
  TsgcTraderChartIndicatorPicker = class(TForm)
  private
    FKinds: TsgcVCLToolbar;
    FParams: TPanel;
    FNames: array [0 .. 2] of TLabel;
    FEdits: array [0 .. 2] of TsgcVCLSpinEdit;
    FActions: TsgcVCLToolbar;
    FMessage: TsgcToolbarItem;
    FKind: TsgcTraderChartIndicatorKind;
    FOnAdd: TsgcTraderChartIndicatorAddEvent;
    procedure OnKindClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnActionClick(Sender: TObject; aItem: TsgcToolbarItem);
    procedure OnPickerDeactivate(Sender: TObject);
    procedure DoSelectKind(aKind: TsgcTraderChartIndicatorKind);
  public
    constructor CreatePicker(aOwner: TComponent);
    procedure ApplyTheme(aTheme: TsgcUITheme);
    { shows the picker with its top left corner at the screen point }
    procedure ShowAt(const aPoint: TPoint);
    property OnAdd: TsgcTraderChartIndicatorAddEvent read FOnAdd write FOnAdd;
  end;

implementation

const
  CS_LEGEND_HEIGHT = 18;
  CS_LEGEND_GAP = 6;
  CS_LEGEND_INSET_X = 6;
  CS_LEGEND_INSET_Y = 4;
  CS_TAG_ADD = 1;
  CS_TAG_DEFAULTS = 2;
  CS_PICKER_WIDTH = 520;

type
  TsgcTraderChartIndicatorColors = record
    Overlay: array [0 .. 5] of TsgcUIColor;
    Line: TsgcUIColor;
    Signal: TsgcUIColor;
    RSI: TsgcUIColor;
    ATR: TsgcUIColor;
  end;

  { the one place of the indicator colours, readable on the dark and the
    light theme }
function DoIndicatorColors: TsgcTraderChartIndicatorColors;
begin
  Result.Overlay[0] := sgcUIARGB(255, $FF, $A7, $26);
  Result.Overlay[1] := sgcUIARGB(255, $42, $A5, $F5);
  Result.Overlay[2] := sgcUIARGB(255, $EC, $40, $7A);
  Result.Overlay[3] := sgcUIARGB(255, $FF, $EE, $58);
  Result.Overlay[4] := sgcUIARGB(255, $AB, $47, $BC);
  Result.Overlay[5] := sgcUIARGB(255, $26, $C6, $DA);
  Result.Line := sgcUIARGB(255, $42, $A5, $F5);
  Result.Signal := sgcUIARGB(255, $FF, $A7, $26);
  Result.RSI := sgcUIARGB(255, $B3, $88, $FF);
  Result.ATR := sgcUIARGB(255, $26, $C6, $DA);
end;

function DoLegendFontName: string;
begin
  if Screen.Fonts.IndexOf('Cascadia Mono') >= 0 then
    Result := 'Cascadia Mono'
  else
    Result := 'Consolas';
end;

{ TsgcTraderChartIndicatorList }

constructor TsgcTraderChartIndicatorList.Create(aOwner: TComponent;
  aChart: TsgcChart; aSource: TsgcChartSeries; aHost: TWinControl;
  const aAxisX, aAxisPrice, aVolumePane: string);
begin
  inherited Create;
  FOwner := aOwner;
  FChart := aChart;
  FSource := aSource;
  FHost := aHost;
  FAxisX := aAxisX;
  FAxisPrice := aAxisPrice;
  FVolumePane := aVolumePane;
  FPriceMask := '0.00';
  FTheme := utDark;
  FItems := TObjectList<TsgcTraderChartIndicatorView>.Create(True);
  FTrash := TObjectList<TPanel>.Create(True);
end;

destructor TsgcTraderChartIndicatorList.Destroy;
begin
  FreeAndNil(FItems);
  FreeAndNil(FTrash);
  inherited;
end;

function TsgcTraderChartIndicatorList.GetCount: Integer;
begin
  Result := FItems.Count;
end;

function TsgcTraderChartIndicatorList.GetItem(aIndex: Integer)
  : TsgcTraderChartIndicatorView;
begin
  Result := FItems[aIndex];
end;

function TsgcTraderChartIndicatorList.Indicators: TsgcTraderChartIndicators;
var
  i: Integer;
begin
  SetLength(Result, FItems.Count);
  for i := 0 to FItems.Count - 1 do
    Result[i] := FItems[i].FIndicator;
end;

procedure TsgcTraderChartIndicatorList.DoNewSeries
  (aView: TsgcTraderChartIndicatorView);
var
  vInd: TsgcTraderChartIndicator;
  vColors: TsgcTraderChartIndicatorColors;
  oMACD: TsgcChartSeries_MACD;
  oStoch: TsgcChartSeries_Stochastic;
  oBB: TsgcChartSeries_Bollinger;
  oSeries: TsgcChartSeries_Indicator;
begin
  vInd := aView.FIndicator;
  vColors := DoIndicatorColors;
  case vInd.Kind of
    tciSMA:
      begin
        oSeries := TsgcChartSeries_SMA.Create(FOwner);
        TsgcChartSeries_SMA(oSeries).Period := vInd.Period;
      end;
    tciEMA:
      begin
        oSeries := TsgcChartSeries_EMA.Create(FOwner);
        TsgcChartSeries_EMA(oSeries).Period := vInd.Period;
      end;
    tciWMA:
      begin
        oSeries := TsgcChartSeries_WMA.Create(FOwner);
        TsgcChartSeries_WMA(oSeries).Period := vInd.Period;
      end;
    tciBollinger:
      begin
        oBB := TsgcChartSeries_Bollinger.Create(FOwner);
        oBB.Period := vInd.Period;
        oBB.Deviations := vInd.Deviations;
        oBB.BandFill := True;
        oSeries := oBB;
      end;
    tciVWAP:
      oSeries := TsgcChartSeries_VWAP.Create(FOwner);
    tciRSI:
      begin
        oSeries := TsgcChartSeries_RSI.Create(FOwner);
        TsgcChartSeries_RSI(oSeries).Period := vInd.Period;
        oSeries.Color := vColors.RSI;
      end;
    tciMACD:
      begin
        oMACD := TsgcChartSeries_MACD.Create(FOwner);
        // fast below slow at every step
        oMACD.FastPeriod := 1;
        oMACD.SlowPeriod := vInd.Slow;
        oMACD.FastPeriod := vInd.Fast;
        oMACD.SignalPeriod := vInd.Signal;
        oMACD.Color := vColors.Line;
        oMACD.SignalColor := vColors.Signal;
        oSeries := oMACD;
      end;
    tciStochastic:
      begin
        oStoch := TsgcChartSeries_Stochastic.Create(FOwner);
        oStoch.KPeriod := vInd.Period;
        oStoch.KSmoothing := vInd.Smoothing;
        oStoch.DPeriod := vInd.Signal;
        oStoch.Color := vColors.Line;
        oStoch.DColor := vColors.Signal;
        oSeries := oStoch;
      end;
  else
    begin
      oSeries := TsgcChartSeries_ATR.Create(FOwner);
      TsgcChartSeries_ATR(oSeries).Period := vInd.Period;
      oSeries.Color := vColors.ATR;
    end;
  end;
  oSeries.Title := sgcTraderChartIndicatorCaption(vInd);
  oSeries.Source := FSource;
  oSeries.AxisX := FAxisX;
  if sgcTraderChartIndicatorOverlay(vInd.Kind) then
    oSeries.AxisY := FAxisPrice
  else
  begin
    Inc(FNextId);
    aView.FPane := FChart.Panes.Add;
    aView.FPane.Name := 'ind' + IntToStr(FNextId);
    // above the volume pane
    if FChart.Panes.Find(FVolumePane) <> nil then
      aView.FPane.Index := FChart.Panes.Find(FVolumePane).Index;
    aView.FAxis := FChart.Axes.Add;
    aView.FAxis.Name := 'I' + IntToStr(FNextId);
    aView.FAxis.Position := capRight;
    aView.FAxis.Pane := aView.FPane.Name;
    if vInd.Kind in [tciRSI, tciStochastic] then
      aView.FAxis.LabelFormat := '0'
    else
      aView.FAxis.LabelFormat := FPriceMask;
    oSeries.AxisY := aView.FAxis.Name;
  end;
  oSeries.Chart := FChart;
  aView.FSeries := oSeries;
end;

procedure TsgcTraderChartIndicatorList.DoNewLegend
  (aView: TsgcTraderChartIndicatorView);
begin
  aView.FLegend := TPanel.Create(FOwner);
  aView.FLegend.Visible := False;
  aView.FLegend.Parent := FHost;
  aView.FLegend.BevelOuter := bvNone;
  aView.FLegend.ParentBackground := False;
  aView.FLegend.ShowCaption := False;
  aView.FLegend.Height := CS_LEGEND_HEIGHT;
  aView.FCaption := TLabel.Create(aView.FLegend);
  aView.FCaption.Parent := aView.FLegend;
  aView.FCaption.Font.Name := DoLegendFontName;
  aView.FCaption.Font.Size := 8;
  aView.FCaption.Caption := sgcTraderChartIndicatorCaption(aView.FIndicator);
  aView.FCaption.SetBounds(4, 2, aView.FCaption.Width, CS_LEGEND_HEIGHT - 4);
  aView.FRemove := TLabel.Create(aView.FLegend);
  aView.FRemove.Parent := aView.FLegend;
  aView.FRemove.Font.Name := DoLegendFontName;
  aView.FRemove.Font.Size := 8;
  aView.FRemove.Font.Style := [fsBold];
  aView.FRemove.Caption := 'x';
  aView.FRemove.Cursor := crHandPoint;
  aView.FRemove.Hint := 'Remove ' + aView.FCaption.Caption;
  aView.FRemove.ShowHint := True;
  aView.FRemove.OnClick := OnRemoveClick;
  aView.FRemove.SetBounds(aView.FCaption.Left + aView.FCaption.Width + 6, 2,
    aView.FRemove.Width, CS_LEGEND_HEIGHT - 4);
  aView.FLegend.Width := aView.FRemove.Left + aView.FRemove.Width + 5;
  aView.FLeft := -1;
  DoThemeLegend(aView);
end;

procedure TsgcTraderChartIndicatorList.DoThemeLegend
  (aView: TsgcTraderChartIndicatorView);
var
  vDef: TsgcUIThemeDef;
begin
  vDef := sgcUIThemeDef(FTheme);
  aView.FLegend.Color := sgcUIColorToVCL(vDef.Surface);
  aView.FCaption.Font.Color := sgcUIColorToVCL(aView.FSeries.EffectiveColor);
  aView.FRemove.Font.Color := sgcUIColorToVCL(vDef.TextMuted);
end;

procedure TsgcTraderChartIndicatorList.DoLayoutPanes;
var
  i, vPanes: Integer;
  vPrice, vEach, vVolume: Double;
  oPane: TsgcChartPane;
begin
  vPanes := 0;
  for i := 0 to FItems.Count - 1 do
    if FItems[i].FPane <> nil then
      Inc(vPanes);
  sgcTraderChartPaneHeights(vPanes, vPrice, vEach, vVolume);
  for i := 0 to FChart.Panes.Count - 1 do
  begin
    oPane := FChart.Panes[i];
    if oPane.Name = FVolumePane then
      oPane.HeightPercent := vVolume
    else if Copy(oPane.Name, 1, 3) = 'ind' then
      oPane.HeightPercent := vEach
    else
      oPane.HeightPercent := vPrice;
  end;
end;

procedure TsgcTraderChartIndicatorList.DoRecolor;
var
  i, vOverlay: Integer;
  vColors: TsgcTraderChartIndicatorColors;
begin
  // the overlays take the palette in their order, so two EMAs differ
  vColors := DoIndicatorColors;
  vOverlay := 0;
  for i := 0 to FItems.Count - 1 do
    if FItems[i].FPane = nil then
    begin
      FItems[i].FSeries.Color := vColors.Overlay
        [vOverlay mod Length(vColors.Overlay)];
      Inc(vOverlay);
      DoThemeLegend(FItems[i]);
    end;
end;

function TsgcTraderChartIndicatorList.Add(const aIndicator
  : TsgcTraderChartIndicator; out aReason: string): Boolean;
var
  oView: TsgcTraderChartIndicatorView;
begin
  Result := sgcTraderChartIndicatorValidate(aIndicator, aReason) and
    sgcTraderChartCanAdd(Indicators, aIndicator.Kind, aReason);
  if not Result then
    Exit;
  oView := TsgcTraderChartIndicatorView.Create;
  oView.FIndicator := aIndicator;
  FChart.BeginUpdate;
  try
    DoNewSeries(oView);
    FItems.Add(oView);
    DoLayoutPanes;
  finally
    FChart.EndUpdate;
  end;
  DoNewLegend(oView);
  DoRecolor;
end;

procedure TsgcTraderChartIndicatorList.Delete(aIndex: Integer);
var
  oView: TsgcTraderChartIndicatorView;
begin
  if (aIndex < 0) or (aIndex >= FItems.Count) then
    Exit;
  oView := FItems[aIndex];
  FChart.BeginUpdate;
  try
    oView.FSeries.Free;
    oView.FAxis.Free;
    oView.FPane.Free;
    oView.FLegend.Free;
    FItems.Delete(aIndex);
    DoLayoutPanes;
  finally
    FChart.EndUpdate;
  end;
  DoRecolor;
end;

procedure TsgcTraderChartIndicatorList.Clear;
begin
  while FItems.Count > 0 do
    Delete(FItems.Count - 1);
end;

procedure TsgcTraderChartIndicatorList.Recalculate;
var
  i: Integer;
begin
  for i := 0 to FItems.Count - 1 do
    FItems[i].FSeries.Recalculate;
end;

procedure TsgcTraderChartIndicatorList.OnRemoveClick(Sender: TObject);
var
  i: Integer;
  oLegend: TPanel;
begin
  for i := 0 to FItems.Count - 1 do
    if FItems[i].FRemove = Sender then
    begin
      // the legend owns the label that is clicked: free it after the click
      oLegend := FItems[i].FLegend;
      FItems[i].FLegend := nil;
      oLegend.Visible := False;
      Delete(i);
      FTrash.Add(oLegend);
      if Assigned(FOnChange) then
        FOnChange(Self);
      Exit;
    end;
end;

procedure TsgcTraderChartIndicatorList.SetPriceMask(const aMask: string);
var
  i: Integer;
begin
  if FPriceMask = aMask then
    Exit;
  FPriceMask := aMask;
  for i := 0 to FItems.Count - 1 do
    if (FItems[i].FAxis <> nil) and
      not(FItems[i].FIndicator.Kind in [tciRSI, tciStochastic]) then
      FItems[i].FAxis.LabelFormat := aMask;
end;

procedure TsgcTraderChartIndicatorList.UpdateLegends(aShow: Boolean);
var
  i, vIndex, vLeft, vTop, vPriceX: Integer;
  oView: TsgcTraderChartIndicatorView;
  vRect: TsgcUIRect;
begin
  // legends removed by a click, freed outside the click
  if FTrash.Count > 0 then
    FTrash.Clear;
  vPriceX := -1;
  for i := 0 to FItems.Count - 1 do
  begin
    oView := FItems[i];
    if oView.FLegend = nil then
      Continue;
    if oView.FPane <> nil then
      vIndex := oView.FPane.Index
    else
      vIndex := 0;
    vRect := FChart.PaneRect(vIndex);
    if not aShow or (vRect.Right <= vRect.Left) then
    begin
      if oView.FLegend.Visible then
        oView.FLegend.Visible := False;
      Continue;
    end;
    vLeft := Trunc(vRect.Left) + CS_LEGEND_INSET_X;
    vTop := Trunc(vRect.Top) + CS_LEGEND_INSET_Y;
    if oView.FPane = nil then
    begin
      // the overlays side by side on the price pane
      if vPriceX >= 0 then
        vLeft := vPriceX;
      vPriceX := vLeft + oView.FLegend.Width + CS_LEGEND_GAP;
    end;
    if (vLeft <> oView.FLeft) or (vTop <> oView.FTop) then
    begin
      oView.FLeft := vLeft;
      oView.FTop := vTop;
      oView.FLegend.SetBounds(vLeft, vTop, oView.FLegend.Width,
        CS_LEGEND_HEIGHT);
    end;
    if not oView.FLegend.Visible then
    begin
      oView.FLegend.Visible := True;
      oView.FLegend.BringToFront;
    end;
  end;
end;

procedure TsgcTraderChartIndicatorList.ApplyTheme(aTheme: TsgcUITheme);
var
  i: Integer;
begin
  FTheme := aTheme;
  for i := 0 to FItems.Count - 1 do
    if FItems[i].FLegend <> nil then
      DoThemeLegend(FItems[i]);
end;

{ TsgcTraderChartIndicatorPicker }

constructor TsgcTraderChartIndicatorPicker.CreatePicker(aOwner: TComponent);
var
  k: TsgcTraderChartIndicatorKind;
  i: Integer;
  oItem: TsgcToolbarItem;
begin
  inherited CreateNew(aOwner);
  Caption := 'Indicators';
  BorderStyle := bsToolWindow;
  Position := poDesigned;
  OnDeactivate := OnPickerDeactivate;
  ClientWidth := CS_PICKER_WIDTH;
  FKinds := TsgcVCLToolbar.Create(Self);
  FKinds.Parent := Self;
  FKinds.Align := alTop;
  FKinds.ShowCaptions := True;
  FKinds.ShowHint := True;
  FKinds.OnItemClick := OnKindClick;
  for k := Low(TsgcTraderChartIndicatorKind)
    to High(TsgcTraderChartIndicatorKind) do
  begin
    if k = tciRSI then
      FKinds.Items.Add.Kind := tikSeparator;
    oItem := FKinds.Items.Add;
    oItem.Kind := tikToggle;
    oItem.GroupIndex := 1;
    oItem.Caption := sgcTraderChartIndicatorName(k);
    if sgcTraderChartIndicatorOverlay(k) then
      oItem.Hint := oItem.Caption + ' on the price pane'
    else
      oItem.Hint := oItem.Caption + ' in its own pane';
    oItem.Tag := Ord(k);
    oItem.Down := k = tciSMA;
  end;
  FParams := TPanel.Create(Self);
  FParams.Parent := Self;
  FParams.Align := alTop;
  FParams.Top := FKinds.Top + FKinds.Height;
  FParams.Height := 36;
  FParams.BevelOuter := bvNone;
  FParams.ParentBackground := False;
  FParams.ShowCaption := False;
  for i := 0 to 2 do
  begin
    FNames[i] := TLabel.Create(Self);
    FNames[i].Parent := FParams;
    FNames[i].SetBounds(8 + i * 168, 10, 60, 16);
    FNames[i].Alignment := taRightJustify;
    FNames[i].AutoSize := False;
    FEdits[i] := TsgcVCLSpinEdit.Create(Self);
    FEdits[i].Parent := FParams;
    FEdits[i].SetBounds(72 + i * 168, 5, 92, 26);
  end;
  FActions := TsgcVCLToolbar.Create(Self);
  FActions.Parent := Self;
  FActions.Align := alTop;
  FActions.Top := FParams.Top + FParams.Height;
  FActions.ShowCaptions := True;
  FActions.OnItemClick := OnActionClick;
  oItem := FActions.Items.Add;
  oItem.Kind := tikButton;
  oItem.Caption := 'Add';
  oItem.Hint := 'Add the indicator to the chart';
  oItem.Tag := CS_TAG_ADD;
  oItem := FActions.Items.Add;
  oItem.Kind := tikButton;
  oItem.Caption := 'Defaults';
  oItem.Hint := 'The usual parameters';
  oItem.Tag := CS_TAG_DEFAULTS;
  FActions.Items.Add.Kind := tikSpacer;
  FMessage := FActions.Items.Add;
  FMessage.Kind := tikLabel;
  ClientHeight := FKinds.Height + FParams.Height + FActions.Height;
  DoSelectKind(tciSMA);
end;

procedure TsgcTraderChartIndicatorPicker.DoSelectKind
  (aKind: TsgcTraderChartIndicatorKind);
var
  i, vDecimals: Integer;
  vMin, vMax: Double;
  vInd: TsgcTraderChartIndicator;
  vShow: Boolean;
begin
  FKind := aKind;
  vInd := sgcTraderChartIndicatorDefault(aKind);
  for i := 0 to 2 do
  begin
    vShow := i < sgcTraderChartIndicatorParamCount(aKind);
    FNames[i].Visible := vShow;
    FEdits[i].Visible := vShow;
    if not vShow then
      Continue;
    sgcTraderChartIndicatorParamRange(aKind, i, vMin, vMax, vDecimals);
    FNames[i].Caption := sgcTraderChartIndicatorParamName(aKind, i);
    FEdits[i].Decimals := vDecimals;
    FEdits[i].MinValue := vMin;
    FEdits[i].MaxValue := vMax;
    if vDecimals > 0 then
      FEdits[i].Increment := 0.1
    else
      FEdits[i].Increment := 1;
    FEdits[i].Value := sgcTraderChartIndicatorGetParam(vInd, i);
  end;
  if FMessage.Caption <> '' then
    FMessage.Caption := '';
end;

procedure TsgcTraderChartIndicatorPicker.OnKindClick(Sender: TObject;
  aItem: TsgcToolbarItem);
begin
  if aItem.Kind <> tikToggle then
    Exit;
  aItem.Down := True;
  DoSelectKind(TsgcTraderChartIndicatorKind(aItem.Tag));
end;

procedure TsgcTraderChartIndicatorPicker.OnActionClick(Sender: TObject;
  aItem: TsgcToolbarItem);
var
  i: Integer;
  vInd: TsgcTraderChartIndicator;
  vReason: string;
begin
  if aItem.Tag = CS_TAG_DEFAULTS then
    DoSelectKind(FKind)
  else if aItem.Tag = CS_TAG_ADD then
  begin
    vInd := sgcTraderChartIndicatorDefault(FKind);
    for i := 0 to sgcTraderChartIndicatorParamCount(FKind) - 1 do
      sgcTraderChartIndicatorSetParam(vInd, i, FEdits[i].Value);
    if Assigned(FOnAdd) and FOnAdd(Self, vInd, vReason) then
      vReason := sgcTraderChartIndicatorCaption(vInd) + ' added';
    FMessage.Caption := vReason;
  end;
end;

procedure TsgcTraderChartIndicatorPicker.OnPickerDeactivate(Sender: TObject);
begin
  Hide;
end;

procedure TsgcTraderChartIndicatorPicker.ApplyTheme(aTheme: TsgcUITheme);
var
  i: Integer;
  vDef: TsgcUIThemeDef;
begin
  vDef := sgcUIThemeDef(aTheme);
  Color := sgcUIColorToVCL(vDef.Background);
  FParams.Color := sgcUIColorToVCL(vDef.Background);
  FKinds.Theme := aTheme;
  FActions.Theme := aTheme;
  for i := 0 to 2 do
  begin
    FNames[i].Font.Color := sgcUIColorToVCL(vDef.Text);
    FEdits[i].Theme := aTheme;
  end;
end;

procedure TsgcTraderChartIndicatorPicker.ShowAt(const aPoint: TPoint);
begin
  Left := aPoint.X;
  Top := aPoint.Y;
  FMessage.Caption := '';
  Show;
end;

end.
