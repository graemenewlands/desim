module github.com/graemenewlands/desim/examples/ops5-dispatch

go 1.23.2

require (
	github.com/graemenewlands/desim v0.0.0
	github.com/graemenewlands/ops5 v0.0.0
)

replace (
	github.com/graemenewlands/desim => ../..
	github.com/graemenewlands/ops5 => ../../../ops5
)
