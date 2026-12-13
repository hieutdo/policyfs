;(function () {
  'use strict'

  var board = document.querySelector('.storage-board')
  if (!board) return

  var controls = board.querySelector('.storage-modes')
  var active = controls.querySelector(':checked')
  board.dataset.mode = active.value
  controls.addEventListener('change', function (event) {
    board.dataset.mode = event.target.value
  })
  controls.hidden = false

  var config = document.querySelector('#example-config details')
  var configLink = board.querySelector('a[href="#example-config"]')
  if (window.location.hash === configLink.hash) config.open = true
  configLink.addEventListener('click', function () {
    config.open = true
  })
})()
