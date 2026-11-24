package snowfall

import "errors"

var ErrHandshakeTimeout = errors.New("handshake timeout")
var ErrDataTooLarge = errors.New("provided data exceeds the maximum payload limit")
