package main

import "sync"

// Analytics — потокобезопасная скользящая статистика
type Analytics struct {
	mu     sync.RWMutex
	window []float64
	size   int
	sum    float64
	sumSq  float64 // для z-score
	count  int
}

func NewAnalytics(windowSize int) *Analytics {
	return &Analytics{
		window: make([]float64, 0, windowSize),
		size:   windowSize,
	}
}

func (a *Analytics) Add(v float64) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if len(a.window) >= a.size {
		// Удаляем самое старое значение
		old := a.window[0]
		a.sum -= old
		a.sumSq -= old * old
		a.window = a.window[1:]
	}
	a.window = append(a.window, v)
	a.sum += v
	a.sumSq += v * v
	a.count++
}

func (a *Analytics) RollingAvg() float64 {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if len(a.window) == 0 {
		return 0
	}
	return a.sum / float64(len(a.window))
}

func (a *Analytics) StdDev() float64 {
	a.mu.RLock()
	defer a.mu.RUnlock()
	n := float64(len(a.window))
	if n < 2 {
		return 0
	}
	mean := a.sum / n
	variance := (a.sumSq / n) - (mean * mean)
	if variance < 0 {
		variance = 0
	}
	
	return sqrt(variance)
}

func (a *Analytics) ZScore(v float64) float64 {
	sd := a.StdDev()
	if sd == 0 {
		return 0
	}
	return (v - a.RollingAvg()) / sd
}

func (a *Analytics) Last() float64 {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if len(a.window) == 0 {
		return 0
	}
	return a.window[len(a.window)-1]
}

func (a *Analytics) WindowSize() int { return a.size }

func (a *Analytics) Count() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.count
}


func sqrt(x float64) float64 {
	if x <= 0 {
		return 0
	}
	z := x
	for i := 0; i < 20; i++ {
		z = (z + x/z) / 2
	}
	return z
}