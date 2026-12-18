# Runs inside the app's trusted coding workspace through its existing command runner.
set -eu
export LC_ALL=C

# Report failures without printing file contents.
fail() {
	printf '%s\n' "$1" >&2
	exit 1
}

# Treat dangling links as existing entries.
exists() {
	[ -e "$1" ] || [ -L "$1" ]
}

# Recognise generated revisions and staging IDs.
hex_value() {
	[ "${#1}" -eq "$2" ] || return 1
	case "$1" in *[!0123456789abcdef]*) return 1;; esac
}

# Read the version of an existing managed cache, or accept a fresh empty directory.
read_version() {
	[ ! -L "$1" ] || fail 'The skill cache must be a real directory.'
	exists "$1" || return 0
	[ -d "$1" ] || fail 'The skill cache must be a directory.'
	if exists "$1/.version"; then
		[ ! -L "$1/.version" ] && [ -f "$1/.version" ] || fail 'Invalid skill cache marker.'
		version=$(cat "$1/.version")
		hex_value "$version" 16 || fail 'Invalid skill cache marker.'
		printf '%s\n' "$version"
		return
	fi
	for entry in "$1"/* "$1"/.[!.]* "$1"/..?*; do
		if exists "$entry"; then fail 'The skill cache must be empty or managed by db3.'; fi
	done
}

# Removes only a directory created or moved by the current installation.
erase_tree() {
	exists "$1" || return 0
	[ -d "$1" ] && [ ! -L "$1" ] || fail 'Expected a managed skill directory.'
	find "$1" -type d -exec chmod u+w {} +
	rm -rf "$1"
}

# Lists bounded manifests, encoded so file content cannot introduce another entry.
discover() {
	root=$(pwd -P)
	if [ -d "./$directory" ]; then
		cd "./$directory"
		physical=$(pwd -P)
		case "$physical/" in "${root%/}/"*) ;; *) fail 'Skill discovery must stay inside the workspace.';; esac
		for child in ./*; do
			[ -d "$child" ] && [ ! -L "$child" ] || continue
			source="$child/SKILL.md"
			[ -f "$source" ] && [ ! -L "$source" ] || continue
			printf '%s' "$directory/${child#./}/SKILL.md" | base64 | tr -d '\n'
			printf '\t'
			head -c 4000 "$source" | base64 | tr -d '\n'
			printf '\n'
		done
	fi
	printf '%s\n' 'db3-skill-manifests-end'
}

# Restores the previous complete cache if promotion fails after moving it aside.
finish_publish() {
	status=$?
	trap - 0
	if [ "$status" -ne 0 ] && exists "$guard/previous"; then
		if exists "$directory"; then exit "$status"; fi
		mv "$guard/previous" "$directory" || exit "$status"
	fi
	erase_tree "$guard"
	exit "$status"
}

# Seals the staged directory and publishes it under a short exclusive guard.
publish() {
	hex_value "$revision" 16 || fail 'Invalid skill catalogue version.'
	owned_stage
	mkdir -m 700 "$guard" || fail 'The skill cache is already being installed.'
	trap finish_publish 0
	trap 'exit 1' HUP INT TERM
	printf '%s\n' 'db3-skills-v1' > "$guard/owner"
	current=$(read_version "$directory")
	if [ "$current" = "$revision" ]; then erase_tree "$stage"; return; fi
	printf '%s\n' "$revision" > "$stage/.version"
	chmod -R a-w "$stage"
	# A writable cache root permits directory renames on BSD as well as Linux.
	chmod u+w "$stage"
	if exists "$directory"; then mv "$directory" "$guard/previous"; fi
	mv "$stage" "$directory"
}

# Checks that a stage is the directory created for this installation.
owned_stage() {
	[ ! -L "$stage" ] && [ -f "$stage/.db3-stage" ] &&
		[ ! -L "$stage/.db3-stage" ] && [ "$(cat "$stage/.db3-stage")" = "$generation" ] ||
		fail 'The skill installation stage is unavailable.'
}

# Recovers a killed installation after the caller has stopped other installers.
recover() {
	exists "$guard" || return 0
	[ -d "$guard" ] && [ ! -L "$guard" ] || fail 'Invalid skill installation guard.'
	# A process can stop between creating an empty guard and writing its owner marker.
	if ! exists "$guard/owner"; then rmdir "$guard"; return; fi
	[ ! -L "$guard/owner" ] && [ -f "$guard/owner" ] &&
		[ "$(cat "$guard/owner")" = 'db3-skills-v1' ] || fail 'Invalid skill installation guard.'
	if exists "$guard/previous"; then
		read_version "$guard/previous" >/dev/null
		if exists "$directory"; then
			read_version "$directory" >/dev/null
		else
			mv "$guard/previous" "$directory"
		fi
	fi
	erase_tree "$guard"
}

operation=$1
directory=$2
if [ "$operation" = discover ]; then
	discover
	exit
fi
guard="$directory.db3-install"
case "$operation" in
	probe) read_version "$directory"; exit;;
	recover) recover; exit;;
esac
generation=$3
hex_value "$generation" 32 || fail 'Invalid skill installation generation.'
stage="$directory.db3-stage-$generation"
case "$operation" in
	prepare)
		read_version "$directory" >/dev/null
		mkdir -p "${directory%/*}/"
		mkdir -m 755 "$stage"
		printf '%s\n' "$generation" > "$stage/.db3-stage"
		;;
	write)
		owned_stage
		name=$4 file=$5 contents=$6
		target="$stage/$name/$file"
		mkdir -p "${target%/*}"
		[ ! -L "$target" ] || fail 'A staged skill file cannot be a link.'
		printf '%s' "$contents" | base64 -d >> "$target"
		case "$file" in scripts/*) chmod a+x "$target";; esac
		;;
	publish) revision=$4; publish;;
	discard) if exists "$stage"; then owned_stage; erase_tree "$stage"; fi;;
	*) fail 'Unknown workspace skill operation.';;
esac
