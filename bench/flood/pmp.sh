#!/bin/bash
# pmp.sh <samples> <interval seconds> [frames per stack, default 30]: sample all thread stacks of pid 1 with gdb and print them.
n=$1; iv=$2; depth=${3:-30}
for i in $(seq "$n"); do
  echo "=== SAMPLE $i"
  gdb -batch -nx -ex "set pagination 0" -ex "set sysroot /proc/1/root" -ex "attach 1" -ex "thread apply all bt $depth" 2>/dev/null | grep -E '^Thread|^#'
  sleep "$iv"
done
