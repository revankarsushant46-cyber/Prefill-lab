package replayapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
)

const maxCalibrationSamples = 32

type prefillSample struct {
	Tokens int64 `json:"tokens"`
	ElapsedUS int64 `json:"elapsed_us"`
}
type residual struct {
	MeanAbsoluteUS float64 `json:"mean_absolute_us"`
	MaxAbsoluteUS int64 `json:"max_absolute_us"`
}
type calibrationReport struct {
	SchemaVersion int `json:"schema_version"`
	Method string `json:"method"`
	Source string `json:"source"`
	PrefillSamples int `json:"prefill_samples"`
	DecodeSamples int `json:"decode_samples"`
	MinPrefillTokens int64 `json:"min_prefill_tokens"`
	MaxPrefillTokens int64 `json:"max_prefill_tokens"`
	PrefillRate int64 `json:"prefill_tokens_per_second"`
	Overhead int64 `json:"step_overhead_us"`
	DecodeStep int64 `json:"decode_step_us"`
	PrefillResidual residual `json:"prefill_residual"`
	DecodeResidual residual `json:"decode_residual"`
}

func serveCalibration(ctx context.Context,w http.ResponseWriter, body []byte){
	fields,err:=strictObject(body,map[string]bool{"prefill":true,"decode_elapsed_us":true})
	if err!=nil||len(fields)!=2{
		fail(w,422,"invalid_calibration","expected prefill observations and decode_elapsed_us array")
		return
	}
	prefillRows,err:=rawList(fields["prefill"],maxCalibrationSamples)
	if err!=nil||len(prefillRows)<2{
		fail(w,422,"invalid_calibration","provide 2 to 32 prefill observations")
		return
	}
	decodeRows,err:=rawList(fields["decode_elapsed_us"],maxCalibrationSamples)
	if err!=nil{
		fail(w,422,"invalid_calibration","provide 1 to 32 decode observations")
		return
	}
	prefill:=make([]prefillSample,0,len(prefillRows))
	decode:=make([]int64,0,len(decodeRows))
	for _,row:=range prefillRows{
		parts,err:=strictObject(row,map[string]bool{"tokens":true,"elapsed_us":true})
		var sample prefillSample
		if err!=nil||len(parts)!=2||json.Unmarshal(row,&sample)!=nil||
			sample.Tokens<1||sample.Tokens>1_048_576||sample.ElapsedUS<1||sample.ElapsedUS>1_000_000_000{
			fail(w,422,"invalid_calibration","prefill tokens or elapsed time outside supported bounds")
			return
		}
		prefill=append(prefill,sample)
	}
	for _,row:=range decodeRows{
		var elapsed int64
		if json.Unmarshal(row,&elapsed)!=nil||elapsed<1||elapsed>1_000_000_000{
			fail(w,422,"invalid_calibration","decode elapsed times must be positive integer microseconds")
			return
		}
		decode=append(decode,elapsed)
	}
	report,err:=calibrate(prefill,decode)
	if ctx.Err()!=nil{
		fail(w,504,"replay_cancelled","request deadline or cancellation reached")
		return
	}
	if err!=nil{
		fail(w,422,"invalid_calibration",err.Error())
		return
	}
	writeJSON(w,200,report)
}

func median(data []float64)float64{
	sort.Float64s(data)
	n:=len(data)
	if n%2==1{return data[n/2]}
	return (data[n/2-1]+data[n/2])/2
}

// Theil–Sen slope: median of pairwise slopes at distinct token counts.
// Estimate overhead from the median intercept, and decode compute time from
// the median supplied isolated decode step minus that overhead. This is an
// interpretable fit to operator-provided observations, not a GPU benchmark,
// confidence interval, or automatic hardware characterization.
func calibrate(prefill []prefillSample,decode []int64)(calibrationReport,error){
	var r calibrationReport
	var slopes []float64
	for i,a:=range prefill{
		for _,b:=range prefill[i+1:]{
			if a.Tokens!=b.Tokens{
				slopes=append(slopes,float64(b.ElapsedUS-a.ElapsedUS)/float64(b.Tokens-a.Tokens))
			}
		}
	}
	if len(slopes)==0{return r,fmt.Errorf("prefill samples need at least two distinct token counts")}
	slope:=median(slopes)
	if slope<=0{return r,fmt.Errorf("fitted prefill slope must be positive")}
	rate:=math.Round(1_000_000/slope)
	if rate<1||rate>1_000_000_000{return r,fmt.Errorf("fitted prefill rate is outside model bounds")}
	intercepts:=make([]float64,0,len(prefill))
	minTokens,maxTokens:=prefill[0].Tokens,prefill[0].Tokens
	for _,s:=range prefill{
		intercepts=append(intercepts,float64(s.ElapsedUS)-slope*float64(s.Tokens))
		minTokens=min(minTokens,s.Tokens)
		maxTokens=max(maxTokens,s.Tokens)
	}
	overhead:=math.Round(median(intercepts))
	if overhead<0||overhead>1_000_000_000{return r,fmt.Errorf("fitted overhead is negative or out of model bounds")}
	decodeElapsed:=make([]float64,len(decode))
	for i,v:=range decode{decodeElapsed[i]=float64(v)}
	decodeStep:=math.Round(median(decodeElapsed)-overhead)
	if decodeStep<1||decodeStep>1_000_000_000{return r,fmt.Errorf("decode observations must exceed the fitted fixed overhead")}
	r=calibrationReport{
		SchemaVersion:1,Method:"theil_sen_prefill_median_decode",Source:"operator_supplied_isolated_iteration_timings",
		PrefillSamples:len(prefill),DecodeSamples:len(decode),MinPrefillTokens:minTokens,MaxPrefillTokens:maxTokens,
		PrefillRate:int64(rate),Overhead:int64(overhead),DecodeStep:int64(decodeStep),
	}
	abs:=func(n int64)int64{if n<0{return -n};return n}
	// Residuals are evaluated against the actual integer/ceiling simulator
	// equation after the fitted parameters have been rounded.
	for _,s:=range prefill{
		n:=s.Tokens*1_000_000
		predicted:=r.Overhead+n/r.PrefillRate
		if n%r.PrefillRate!=0{predicted++}
		e:=abs(predicted-s.ElapsedUS)
		r.PrefillResidual.MaxAbsoluteUS=max(r.PrefillResidual.MaxAbsoluteUS,e)
		r.PrefillResidual.MeanAbsoluteUS+=float64(e)/float64(len(prefill))
	}
	for _,s:=range decode{
		e:=abs(r.Overhead+r.DecodeStep-s)
		r.DecodeResidual.MaxAbsoluteUS=max(r.DecodeResidual.MaxAbsoluteUS,e)
		r.DecodeResidual.MeanAbsoluteUS+=float64(e)/float64(len(decode))
	}
	return r,nil
}
