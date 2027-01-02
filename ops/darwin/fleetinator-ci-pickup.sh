#!/bin/bash
set -eu
slot=${CI_SLOT_NAME:?}
touch "/Volumes/CI/slots/${slot##*-}/runner/.fleetinator-pickup"
