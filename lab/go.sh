#!/bin/bash
# go.sh <set> <times>: the filters live here, because | and quotes do not survive the way from Git Bash into WSL.
case $1 in
  kill) f='FullyQualifiedName~KillTests';;
  default) f='FullyQualifiedName~RebalanceDefaultTests';;
  coop) f='FullyQualifiedName~RebalanceCooperativeTests';;
  throw) f='FullyQualifiedName~ThrowTests';;
  stop) f='FullyQualifiedName~StopTests';;
  *) exit 2;;
esac
CPUS=${3:-1.25} exec bash "$(dirname "$0")/run.sh" "$4$1" "$2" "$f"
