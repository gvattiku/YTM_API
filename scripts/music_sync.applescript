on run argv
	if (count of argv) < 1 then error "Missing managed playlist name"
	set playlistName to item 1 of argv
	if ((count of argv) - 1) mod 4 is not 0 then error "Expected path/marker/persistent-id/confidence argument groups"
	set outputLines to {}
	tell application "Music"
		set libraryRef to library playlist 1
		if exists user playlist playlistName then
			set targetPlaylist to user playlist playlistName
		else
			set targetPlaylist to make new user playlist with properties {name:playlistName, description:"Managed by desi-ipod-builder. Its membership is rebuilt from YouTube Music; library tracks are never deleted."}
		end if

		-- This only removes entries from our namespaced managed playlist.
		repeat while (count of tracks of targetPlaylist) > 0
			delete track 1 of targetPlaylist
		end repeat

		repeat with argumentIndex from 2 to (count of argv) by 4
			set filePath to item argumentIndex of argv
			set marker to item (argumentIndex + 1) of argv
			set knownPersistentID to item (argumentIndex + 2) of argv
			set confidenceStars to item (argumentIndex + 3) of argv as integer
			set fileAlias to POSIX file filePath
			set matches to {}
			set isNewTrack to false
			if knownPersistentID is not "" then
				set matches to every file track of libraryRef whose persistent ID is knownPersistentID
			end if
			if (count of matches) is 0 then
				set matches to every file track of libraryRef whose comment is marker
			end if
			if (count of matches) is 0 then
				set matches to every file track of libraryRef whose location is fileAlias
			end if
			if (count of matches) > 0 then
				set libraryTrack to item 1 of matches
			else
				set addedTracks to add {fileAlias} to libraryRef
				if class of addedTracks is list then
					set libraryTrack to item 1 of addedTracks
				set isNewTrack to true
				else
					set libraryTrack to addedTracks
				end if
			end if
			if isNewTrack and confidenceStars > 0 then set rating of libraryTrack to confidenceStars * 20
			if comment of libraryTrack is not marker then set comment of libraryTrack to marker
			duplicate libraryTrack to targetPlaylist
			set end of outputLines to marker & tab & (persistent ID of libraryTrack)
		end repeat
	end tell
	set AppleScript's text item delimiters to linefeed
	return outputLines as text
end run
