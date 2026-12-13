package compare

import "io"

type Record struct {
	Profile string
}

type Result struct {
	Compared int
	Matched  int
	First    string
}

func Parse(r io.Reader) (Record, error) { return Record{}, nil }

func Compare(evaluator, original Record) Result { return Result{} }
