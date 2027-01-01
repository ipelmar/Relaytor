package relaytor

// These helpers run with session.mu held. The receive queue already applies
// backpressure by withholding acknowledgements when its bounded queue is full.
func (session *Session) activeSendWindow() int {
	if !session.options.AdaptiveSendWindow {
		return session.options.SendWindow
	}
	if session.preferredPath == nil {
		return min(4, session.options.SendWindow)
	}
	return session.preferredPath.currentSendWindow()
}
func (path *sessionPath) currentSendWindow() int {
	if path.sendWindow == 0 {
		path.sendWindow = min(4, path.session.options.SendWindow)
	}
	return path.sendWindow
}
func (path *sessionPath) advanceSendWindow(frames uint64) {
	if !path.session.options.AdaptiveSendWindow {
		return
	}
	path.acknowledgedCredit += frames
	for path.acknowledgedCredit >= uint64(path.currentSendWindow()) {
		path.acknowledgedCredit -= uint64(path.currentSendWindow())
		path.sendWindow = min(path.session.options.SendWindow, path.sendWindow+1)
	}
}
func (path *sessionPath) reduceSendWindow() {
	if !path.session.options.AdaptiveSendWindow {
		return
	}
	path.sendWindow = max(1, path.currentSendWindow()/2)
	path.acknowledgedCredit = 0
}
