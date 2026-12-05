# [alibaba/clusterdata](https://github.com/alibaba/clusterdata)

Reads the openb trace into typed node and pod rows (`ReadNodes`, `ReadPods`) and
holds what more than one experiment uses: mixing the pods (`MixPods`) and the
pieces of the Node and ReplicaSet every GPU representation shares, plus
what the openb entry points do alike (`IDPart` for a number in a scenario name,
`OpenbInputID` for checking the `--pods` file name). Each
experiment's directory decides how the rows become events.
