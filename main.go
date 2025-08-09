package main

import (
	"context"
	"fmt"
	"sync"
)

type iterableResult struct {
	number int
}

type operationsResult struct {
	worker  int
	number  int
	squared int
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Gera números de 0..9
	ich := iterable(ctx)

	// Cria 3 workers para processar em paralelo
	wks := make([]<-chan operationsResult, 3)
	for i := range wks {
		wks[i] = process(ctx, i, ich)
	}

	// Junta todos os canais e imprime resultados
	for op := range fanIn(ctx, wks...) {
		fmt.Printf("%#v\n", op)
	}
}

// iterable gera números de 0 a 9 e envia no canal
func iterable(ctx context.Context) <-chan iterableResult {
	ch := make(chan iterableResult, 10) // buffer para evitar bloqueios
	go func() {
		defer close(ch)
		for i := 0; i < 10; i++ {
			select {
			case ch <- iterableResult{number: i}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch
}

// process processa números e calcula o quadrado
func process(ctx context.Context, id int, in <-chan iterableResult) <-chan operationsResult {
	ch := make(chan operationsResult, 5) // buffer ajuda no throughput
	go func() {
		defer close(ch)
		for n := range in {
			select {
			case ch <- operationsResult{
				worker:  id,
				number:  n.number,
				squared: n.number * n.number,
			}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch
}

// fanIn junta múltiplos canais de saída (fan-in)
func fanIn(ctx context.Context, ops ...<-chan operationsResult) <-chan operationsResult {
	var wg sync.WaitGroup
	out := make(chan operationsResult)
	wg.Add(len(ops))

	for _, ch := range ops {
		go func(c <-chan operationsResult) {
			defer wg.Done()
			for n := range c {
				select {
				case out <- n:
				case <-ctx.Done():
					return
				}
			}
		}(ch)
	}

	go func() {
		wg.Wait()
		close(out)
	}()

	return out
}
