{ ***************************************************************************
  sgcTrader component

  written by eSeGeCe
  copyright © 2026
  Email : info@esegece.com
  Web : https://www.esegece.com
  *************************************************************************** }

unit sgcTrader_Decimal;

{$I sgcVer.inc}

interface

uses
  System.SysUtils;

type
  EsgcTraderDecimal = class(Exception);

  { rounding to a step: trmFloor toward minus infinity, trmCeil toward plus
    infinity, trmNearest half away from zero, trmTruncate toward zero }
  TsgcTraderRoundMode = (trmFloor, trmCeil, trmNearest, trmTruncate);

  { exact decimal value = Mantissa / 10^Scale, Scale 0..18. The mantissa
    range is symmetric, -High(Int64)..High(Int64). No conversion goes through
    a float, except ToDouble (display, indicators and PnL estimates). }
  TsgcTraderDecimal = record
  public
    Mantissa: Int64;
    Scale: Byte;
  public
    class function Create(aMantissa: Int64; aScale: Byte = 0)
      : TsgcTraderDecimal; static;
    class function Zero: TsgcTraderDecimal; static;
    { '.' is always the separator, FormatSettings is ignored. Accepts an
      optional sign, ".5", "5." and exponent forms ("1e-8", "1.5E+3").
      The result is normalised (no trailing zeros in the mantissa). Returns
      False on empty input, spaces, any invalid character, more than 18
      decimals or a mantissa beyond Int64. }
    class function TryParse(const S: string; out D: TsgcTraderDecimal)
      : Boolean; static;
    class function Parse(const S: string): TsgcTraderDecimal; static;
    { canonical form: no trailing zeros, no exponent, "0" for zero }
    function ToString: string;
    { exactly aScale decimals (0..18), rounded half to even when needed }
    function ToStringScale(aScale: Integer): string;
    class function Compare(const A, B: TsgcTraderDecimal): Integer; static;
    function Equals(const aValue: TsgcTraderDecimal): Boolean;
    function IsZero: Boolean;
    function Sign: Integer;
    function Negate: TsgcTraderDecimal;
    function Abs: TsgcTraderDecimal;
    { Add, Subtract and MulInt raise EsgcTraderDecimal on overflow }
    function Add(const aValue: TsgcTraderDecimal): TsgcTraderDecimal;
    function Subtract(const aValue: TsgcTraderDecimal): TsgcTraderDecimal;
    function MulInt(aMultiplier: Int64): TsgcTraderDecimal;
    { rounds to a multiple of aStep (aStep > 0); the result has the scale of
      aStep }
    function RoundToStep(const aStep: TsgcTraderDecimal;
      aMode: TsgcTraderRoundMode): TsgcTraderDecimal;
    { number of steps, only when the value is an exact multiple of aStep }
    function TryToTicks(const aStep: TsgcTraderDecimal;
      out aTicks: Int64): Boolean;
    function ToTicks(const aStep: TsgcTraderDecimal): Int64;
    class function FromTicks(aTicks: Int64; const aStep: TsgcTraderDecimal)
      : TsgcTraderDecimal; static;
    function ToDouble: Double;
    class operator Equal(const A, B: TsgcTraderDecimal): Boolean;
    class operator NotEqual(const A, B: TsgcTraderDecimal): Boolean;
    class operator LessThan(const A, B: TsgcTraderDecimal): Boolean;
    class operator LessThanOrEqual(const A, B: TsgcTraderDecimal): Boolean;
    class operator GreaterThan(const A, B: TsgcTraderDecimal): Boolean;
    class operator GreaterThanOrEqual(const A, B: TsgcTraderDecimal): Boolean;
    class operator Add(const A, B: TsgcTraderDecimal): TsgcTraderDecimal;
    class operator Subtract(const A, B: TsgcTraderDecimal): TsgcTraderDecimal;
    class operator Negative(const A: TsgcTraderDecimal): TsgcTraderDecimal;
  end;

implementation

const
  CS_MAX_SCALE = 18;
  CS_POW10: array [0 .. CS_MAX_SCALE] of Int64 = (1, 10, 100, 1000, 10000,
    100000, 1000000, 10000000, 100000000, 1000000000, 10000000000, 100000000000,
    1000000000000, 10000000000000, 100000000000000, 1000000000000000,
    10000000000000000, 100000000000000000, 1000000000000000000);

procedure DoRaise(const aMessage: string);
begin
  raise EsgcTraderDecimal.Create(aMessage);
end;

procedure DoRaiseOverflow;
begin
  DoRaise('decimal overflow');
end;

function DoPow10(aScale: Integer): Int64;
begin
  if (aScale < 0) or (aScale > CS_MAX_SCALE) then
    DoRaise(Format('invalid decimal scale %d', [aScale]));
  Result := CS_POW10[aScale];
end;

function DoCompareInt64(A, B: Int64): Integer;
begin
  if A < B then
    Result := -1
  else if A > B then
    Result := 1
  else
    Result := 0;
end;

function DoUAbs(aValue: Int64): UInt64;
begin
  if aValue < 0 then
    Result := UInt64(-(aValue + 1)) + 1
  else
    Result := UInt64(aValue);
end;

// A + B inside the symmetric range, never wraps
function DoTryAdd(A, B: Int64; out aResult: Int64): Boolean;
begin
  aResult := 0;
  Result := False;
  if (B > 0) and (A > High(Int64) - B) then
    Exit;
  if (B < 0) and (A < - High(Int64) - B) then
    Exit;
  aResult := A + B;
  Result := True;
end;

// A * B inside the symmetric range, never wraps
function DoTryMul(A, B: Int64; out aResult: Int64): Boolean;
var
  vA, vB: Int64;
begin
  aResult := 0;
  if (A = 0) or (B = 0) then
    Exit(True);
  Result := False;
  if (A = Low(Int64)) or (B = Low(Int64)) then
    Exit;
  vA := System.Abs(A);
  vB := System.Abs(B);
  if vA > High(Int64) div vB then
    Exit;
  aResult := vA * vB;
  if (A < 0) <> (B < 0) then
    aResult := -aResult;
  Result := True;
end;

procedure DoNormalize(var aMantissa: Int64; var aScale: Integer);
begin
  if aMantissa = 0 then
  begin
    aScale := 0;
    Exit;
  end;
  while (aScale > 0) and (aMantissa mod 10 = 0) do
  begin
    aMantissa := aMantissa div 10;
    Dec(aScale);
  end;
end;

function DoTryAlignRaw(aMantissaA: Int64; aScaleA: Integer; aMantissaB: Int64;
  aScaleB: Integer; out aA, aB: Int64; out aScale: Integer): Boolean;
begin
  if aScaleA >= aScaleB then
    aScale := aScaleA
  else
    aScale := aScaleB;
  Result := DoTryMul(aMantissaA, DoPow10(aScale - aScaleA), aA) and
    DoTryMul(aMantissaB, DoPow10(aScale - aScaleB), aB);
end;

// both mantissas at the same scale; retries with normalised values
function DoTryAlign(const A, B: TsgcTraderDecimal; out aA, aB: Int64;
  out aScale: Integer): Boolean;
var
  vMantissaA, vMantissaB: Int64;
  vScaleA, vScaleB: Integer;
begin
  if (A.Scale > CS_MAX_SCALE) or (B.Scale > CS_MAX_SCALE) then
    DoRaise('invalid decimal scale');
  Result := DoTryAlignRaw(A.Mantissa, A.Scale, B.Mantissa, B.Scale, aA,
    aB, aScale);
  if not Result then
  begin
    vMantissaA := A.Mantissa;
    vScaleA := A.Scale;
    vMantissaB := B.Mantissa;
    vScaleB := B.Scale;
    DoNormalize(vMantissaA, vScaleA);
    DoNormalize(vMantissaB, vScaleB);
    Result := DoTryAlignRaw(vMantissaA, vScaleA, vMantissaB, vScaleB, aA,
      aB, aScale);
  end;
end;

// aMantissa / aDivisor rounded half to even
function DoDivHalfEven(aMantissa, aDivisor: Int64): Int64;
var
  vRemainder: Int64;
begin
  Result := aMantissa div aDivisor;
  vRemainder := System.Abs(aMantissa mod aDivisor);
  if (vRemainder > aDivisor - vRemainder) or
    ((vRemainder = aDivisor - vRemainder) and Odd(Result)) then
  begin
    if aMantissa > 0 then
      Inc(Result)
    else
      Dec(Result);
  end;
end;

// aMantissa / 10^aScale written with aDecimals (>= aScale) decimals
function DoFormat(aMantissa: Int64; aScale, aDecimals: Integer): string;
var
  vLength: Integer;
begin
  Result := UIntToStr(DoUAbs(aMantissa));
  if aScale > 0 then
  begin
    vLength := Length(Result);
    if vLength <= aScale then
      Result := StringOfChar('0', aScale - vLength + 1) + Result;
    Insert('.', Result, Length(Result) - aScale + 1);
  end;
  if aDecimals > aScale then
  begin
    if aScale = 0 then
      Result := Result + '.';
    Result := Result + StringOfChar('0', aDecimals - aScale);
  end;
  if aMantissa < 0 then
    Result := '-' + Result;
end;

class function TsgcTraderDecimal.Create(aMantissa: Int64; aScale: Byte)
  : TsgcTraderDecimal;
begin
  if aScale > CS_MAX_SCALE then
    DoRaise(Format('invalid decimal scale %d', [aScale]));
  if aMantissa = Low(Int64) then
    DoRaiseOverflow;
  Result.Mantissa := aMantissa;
  Result.Scale := aScale;
end;

class function TsgcTraderDecimal.Zero: TsgcTraderDecimal;
begin
  Result.Mantissa := 0;
  Result.Scale := 0;
end;

class function TsgcTraderDecimal.TryParse(const S: string;
  out D: TsgcTraderDecimal): Boolean;
var
  i, vLength, vIntStart, vIntLength, vFracStart, vFracLength: Integer;
  vTotal, vFirst, vLast, k, vDigit: Integer;
  vNegative, vExpNegative: Boolean;
  vExponent, vScale, vMantissa: Int64;

  function DoDigitAt(aIndex: Integer): Char;
  begin
    if aIndex < vIntLength then
      Result := S[vIntStart + aIndex]
    else
      Result := S[vFracStart + aIndex - vIntLength];
  end;

  function DoIsDigit(aIndex: Integer): Boolean;
  begin
    Result := (aIndex <= vLength) and (S[aIndex] >= '0') and (S[aIndex] <= '9');
  end;

begin
  D.Mantissa := 0;
  D.Scale := 0;
  Result := False;
  vLength := Length(S);
  if vLength = 0 then
    Exit;
  i := 1;
  // sign
  vNegative := False;
  if (S[i] = '+') or (S[i] = '-') then
  begin
    vNegative := S[i] = '-';
    Inc(i);
  end;
  // integer part
  vIntStart := i;
  while DoIsDigit(i) do
    Inc(i);
  vIntLength := i - vIntStart;
  // fraction part
  vFracStart := i;
  vFracLength := 0;
  if (i <= vLength) and (S[i] = '.') then
  begin
    Inc(i);
    vFracStart := i;
    while DoIsDigit(i) do
      Inc(i);
    vFracLength := i - vFracStart;
  end;
  if vIntLength + vFracLength = 0 then
    Exit;
  // exponent, clamped so a huge exponent cannot wrap
  vExponent := 0;
  if (i <= vLength) and ((S[i] = 'e') or (S[i] = 'E')) then
  begin
    Inc(i);
    vExpNegative := False;
    if (i <= vLength) and ((S[i] = '+') or (S[i] = '-')) then
    begin
      vExpNegative := S[i] = '-';
      Inc(i);
    end;
    if not DoIsDigit(i) then
      Exit;
    while DoIsDigit(i) do
    begin
      if vExponent < 100000 then
        vExponent := vExponent * 10 + Ord(S[i]) - Ord('0');
      Inc(i);
    end;
    if vExpNegative then
      vExponent := -vExponent;
  end;
  if i <= vLength then
    Exit;
  // significant digits
  vTotal := vIntLength + vFracLength;
  vFirst := -1;
  for k := 0 to vTotal - 1 do
    if DoDigitAt(k) <> '0' then
    begin
      vFirst := k;
      Break;
    end;
  if vFirst < 0 then
  begin
    Result := True; // zero
    Exit;
  end;
  vLast := vTotal - 1;
  while DoDigitAt(vLast) = '0' do
    Dec(vLast);
  if vLast - vFirst + 1 > 19 then
    Exit;
  vMantissa := 0;
  for k := vFirst to vLast do
  begin
    vDigit := Ord(DoDigitAt(k)) - Ord('0');
    if vMantissa > (High(Int64) - vDigit) div 10 then
      Exit;
    vMantissa := vMantissa * 10 + vDigit;
  end;
  vScale := Int64(vFracLength) - vExponent - (vTotal - 1 - vLast);
  if vScale > CS_MAX_SCALE then
    Exit;
  if vScale < 0 then
  begin
    if -vScale > CS_MAX_SCALE then
      Exit;
    if vMantissa > High(Int64) div CS_POW10[-vScale] then
      Exit;
    vMantissa := vMantissa * CS_POW10[-vScale];
    vScale := 0;
  end;
  if vNegative then
    vMantissa := -vMantissa;
  D.Mantissa := vMantissa;
  D.Scale := vScale;
  Result := True;
end;

class function TsgcTraderDecimal.Parse(const S: string): TsgcTraderDecimal;
begin
  if not TryParse(S, Result) then
    DoRaise(Format('invalid decimal "%s"', [S]));
end;

function TsgcTraderDecimal.ToString: string;
var
  vMantissa: Int64;
  vScale: Integer;
begin
  vMantissa := Mantissa;
  vScale := Scale;
  DoPow10(vScale);
  DoNormalize(vMantissa, vScale);
  Result := DoFormat(vMantissa, vScale, vScale);
end;

function TsgcTraderDecimal.ToStringScale(aScale: Integer): string;
begin
  DoPow10(aScale);
  DoPow10(Scale);
  if Scale <= aScale then
    Result := DoFormat(Mantissa, Scale, aScale)
  else
    Result := DoFormat(DoDivHalfEven(Mantissa, CS_POW10[Scale - aScale]),
      aScale, aScale);
end;

class function TsgcTraderDecimal.Compare(const A, B: TsgcTraderDecimal)
  : Integer;
var
  vPowA, vPowB: Int64;
begin
  if A.Scale = B.Scale then
    Exit(DoCompareInt64(A.Mantissa, B.Mantissa));
  // integer parts first (truncated, so the ranges never overlap), then the
  // fractions scaled to 18 digits; nothing can overflow
  vPowA := DoPow10(A.Scale);
  vPowB := DoPow10(B.Scale);
  Result := DoCompareInt64(A.Mantissa div vPowA, B.Mantissa div vPowB);
  if Result = 0 then
    Result := DoCompareInt64((A.Mantissa mod vPowA) * CS_POW10
      [CS_MAX_SCALE - A.Scale], (B.Mantissa mod vPowB) *
      CS_POW10[CS_MAX_SCALE - B.Scale]);
end;

function TsgcTraderDecimal.Equals(const aValue: TsgcTraderDecimal): Boolean;
begin
  Result := Compare(Self, aValue) = 0;
end;

function TsgcTraderDecimal.IsZero: Boolean;
begin
  Result := Mantissa = 0;
end;

function TsgcTraderDecimal.Sign: Integer;
begin
  Result := DoCompareInt64(Mantissa, 0);
end;

function TsgcTraderDecimal.Negate: TsgcTraderDecimal;
begin
  if Mantissa = Low(Int64) then
    DoRaiseOverflow;
  Result.Mantissa := -Mantissa;
  Result.Scale := Scale;
end;

function TsgcTraderDecimal.Abs: TsgcTraderDecimal;
begin
  if Mantissa < 0 then
    Result := Negate
  else
    Result := Self;
end;

function TsgcTraderDecimal.Add(const aValue: TsgcTraderDecimal)
  : TsgcTraderDecimal;
var
  vA, vB, vSum: Int64;
  vScale: Integer;
begin
  if not DoTryAlign(Self, aValue, vA, vB, vScale) then
    DoRaiseOverflow;
  if not DoTryAdd(vA, vB, vSum) then
    DoRaiseOverflow;
  Result.Mantissa := vSum;
  Result.Scale := vScale;
end;

function TsgcTraderDecimal.Subtract(const aValue: TsgcTraderDecimal)
  : TsgcTraderDecimal;
begin
  Result := Add(aValue.Negate);
end;

function TsgcTraderDecimal.MulInt(aMultiplier: Int64): TsgcTraderDecimal;
var
  vMantissa, vProduct: Int64;
  vScale: Integer;
begin
  vMantissa := Mantissa;
  vScale := Scale;
  DoPow10(vScale);
  if not DoTryMul(vMantissa, aMultiplier, vProduct) then
  begin
    DoNormalize(vMantissa, vScale);
    if not DoTryMul(vMantissa, aMultiplier, vProduct) then
      DoRaiseOverflow;
  end;
  Result.Mantissa := vProduct;
  Result.Scale := vScale;
end;

function TsgcTraderDecimal.RoundToStep(const aStep: TsgcTraderDecimal;
  aMode: TsgcTraderRoundMode): TsgcTraderDecimal;
var
  vA, vB, vTicks, vRemainder: Int64;
  vScale: Integer;
begin
  if aStep.Mantissa <= 0 then
    DoRaise('the rounding step must be positive');
  if not DoTryAlign(Self, aStep, vA, vB, vScale) then
    DoRaiseOverflow;
  vTicks := vA div vB;
  vRemainder := vA mod vB;
  if vRemainder <> 0 then
    case aMode of
      trmFloor:
        if vRemainder < 0 then
          Dec(vTicks);
      trmCeil:
        if vRemainder > 0 then
          Inc(vTicks);
      trmNearest:
        if System.Abs(vRemainder) >= vB - System.Abs(vRemainder) then
        begin
          if vRemainder > 0 then
            Inc(vTicks)
          else
            Dec(vTicks);
        end;
      trmTruncate:
        ;
    end;
  Result := FromTicks(vTicks, aStep);
end;

function TsgcTraderDecimal.TryToTicks(const aStep: TsgcTraderDecimal;
  out aTicks: Int64): Boolean;
var
  vA, vB: Int64;
  vScale: Integer;
begin
  aTicks := 0;
  Result := False;
  if aStep.Mantissa <= 0 then
    Exit;
  if not DoTryAlign(Self, aStep, vA, vB, vScale) then
    Exit;
  if vA mod vB <> 0 then
    Exit;
  aTicks := vA div vB;
  Result := True;
end;

function TsgcTraderDecimal.ToTicks(const aStep: TsgcTraderDecimal): Int64;
begin
  if not TryToTicks(aStep, Result) then
    DoRaise(Format('%s is not a multiple of %s', [ToString, aStep.ToString]));
end;

class function TsgcTraderDecimal.FromTicks(aTicks: Int64;
  const aStep: TsgcTraderDecimal): TsgcTraderDecimal;
var
  vProduct: Int64;
begin
  DoPow10(aStep.Scale);
  if not DoTryMul(aTicks, aStep.Mantissa, vProduct) then
    DoRaiseOverflow;
  Result.Mantissa := vProduct;
  Result.Scale := aStep.Scale;
end;

function TsgcTraderDecimal.ToDouble: Double;
begin
  Result := Mantissa / DoPow10(Scale);
end;

class operator TsgcTraderDecimal.Equal(const A, B: TsgcTraderDecimal): Boolean;
begin
  Result := Compare(A, B) = 0;
end;

class operator TsgcTraderDecimal.NotEqual(const A,
  B: TsgcTraderDecimal): Boolean;
begin
  Result := Compare(A, B) <> 0;
end;

class operator TsgcTraderDecimal.LessThan(const A,
  B: TsgcTraderDecimal): Boolean;
begin
  Result := Compare(A, B) < 0;
end;

class operator TsgcTraderDecimal.LessThanOrEqual(const A,
  B: TsgcTraderDecimal): Boolean;
begin
  Result := Compare(A, B) <= 0;
end;

class operator TsgcTraderDecimal.GreaterThan(const A,
  B: TsgcTraderDecimal): Boolean;
begin
  Result := Compare(A, B) > 0;
end;

class operator TsgcTraderDecimal.GreaterThanOrEqual(const A,
  B: TsgcTraderDecimal): Boolean;
begin
  Result := Compare(A, B) >= 0;
end;

class operator TsgcTraderDecimal.Add(const A, B: TsgcTraderDecimal)
  : TsgcTraderDecimal;
begin
  Result := A.Add(B);
end;

class operator TsgcTraderDecimal.Subtract(const A, B: TsgcTraderDecimal)
  : TsgcTraderDecimal;
begin
  Result := A.Subtract(B);
end;

class operator TsgcTraderDecimal.Negative(const A: TsgcTraderDecimal)
  : TsgcTraderDecimal;
begin
  Result := A.Negate;
end;

end.
